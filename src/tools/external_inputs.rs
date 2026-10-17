//! The agreed inputs that live outside the repository: the Wikimedia formulas
//! and signature (`data/Wikimedia_stream/live`, gitignored, main checkout
//! only), the Wikimedia 1M-line excerpts (`rc_1M.log`, `rc_a600_1M.log`), the
//! permuted Nokia excerpt of the TACAS artifact and its copy whose ELAPSED
//! claims carry no timestamp. Each reference names its root, its path below
//! the root and its SHA-256, so a run can prove it read the agreed bytes.
//! Nothing here copies a file.

use std::path::{Path, PathBuf};
use std::process::Command;

/// A directory that holds agreed inputs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Root {
    WikimediaLive,
    RcExcerpts,
    NokiaSynthetic,
    /// The thesis runs' harness directory: converted copies of agreed inputs.
    Harness,
}

impl Root {
    pub const ALL: [Root; 4] = [Root::WikimediaLive, Root::RcExcerpts, Root::NokiaSynthetic, Root::Harness];

    /// The environment variable that overrides the default directory.
    pub fn env_var(self) -> &'static str {
        match self {
            Root::WikimediaLive => "TIMELYMON_WIKIMEDIA_LIVE",
            Root::RcExcerpts => "TIMELYMON_RC_EXCERPTS",
            Root::NokiaSynthetic => "TIMELYMON_NOKIA_SYNTHETIC",
            Root::Harness => "TIMELYMON_HARNESS",
        }
    }

    /// The directory used when the environment does not override it.
    pub fn default_dir(self) -> &'static str {
        match self {
            Root::WikimediaLive => "/Users/krq770/CLionProjects/timelymon/data/Wikimedia_stream/live",
            Root::RcExcerpts => {
                "/Users/krq770/PycharmProjects/thesis_runs/tpi_perf_port_20261013/harness/base_inputs"
            }
            Root::NokiaSynthetic => "/Users/krq770/Desktop/tacas_submission/data/synthetic",
            Root::Harness => "/Users/krq770/PycharmProjects/thesis_runs/tpi_perf_port_20261013/harness",
        }
    }

    /// Env override first, else the default:
    /// TIMELYMON_WIKIMEDIA_LIVE  -> L
    /// TIMELYMON_RC_EXCERPTS     -> B
    /// TIMELYMON_NOKIA_SYNTHETIC -> N
    /// TIMELYMON_HARNESS         -> H
    pub fn dir(self) -> PathBuf {
        match std::env::var_os(self.env_var()) {
            Some(dir) if !dir.is_empty() => PathBuf::from(dir),
            _ => PathBuf::from(self.default_dir()),
        }
    }
}

/// One agreed input file: where it is and the bytes it must have.
#[derive(Clone, Copy, Debug)]
pub struct InputRef {
    pub root: Root,
    pub rel: &'static str,
    pub sha256: &'static str,
}

impl InputRef {
    pub fn path(&self) -> PathBuf {
        self.root.dir().join(self.rel)
    }

    pub fn exists(&self) -> bool {
        self.path().is_file()
    }

    /// `/usr/bin/shasum -a 256 <path>` via std::process::Command (no new crate);
    /// Err names expected vs actual. Never copies the file.
    pub fn check_digest(&self) -> Result<(), String> {
        check_file_digest(&self.path(), self.sha256)
    }
}

/// The agreed files, each named once with its digest; verify's operator matrix
/// and scale's lanes both refer to these constants.
pub mod agreed {
    use super::{InputRef, Root};

    const fn rc(rel: &'static str, sha256: &'static str) -> InputRef {
        InputRef { root: Root::RcExcerpts, rel, sha256 }
    }

    const fn live(rel: &'static str, sha256: &'static str) -> InputRef {
        InputRef { root: Root::WikimediaLive, rel, sha256 }
    }

    const fn nokia(rel: &'static str, sha256: &'static str) -> InputRef {
        InputRef { root: Root::NokiaSynthetic, rel, sha256 }
    }

    const fn harness(rel: &'static str, sha256: &'static str) -> InputRef {
        InputRef { root: Root::Harness, rel, sha256 }
    }

    /// The Wikimedia 1M-line recentchange excerpt (thesis R1-R4).
    pub const RC_1M: InputRef = rc("rc_1M.log", "5b7cffb63297ad6fc8e7f9293599023dc4626af6e5842a250540edb89cc9cab2");
    /// The same excerpt with a600 claims (thesis R5-R7).
    pub const RC_A600_1M: InputRef =
        rc("rc_a600_1M.log", "2f800395559b433ffb152249d6e8d2a8c7dbdaa7cbf79f490409cb4e26984dec");
    pub const RC_SIG: InputRef =
        live("recentchange.sig", "261ac0f1e9848632f52bcd59f14a4d0f521f6bfc979ec633b17f3a90bdf601d8");

    // Thesis R1-R7. Thesis R5/R6/R7 are the artifact's R6/R7/R8 files.
    pub const WM_R1: InputRef = live(
        "progress_free_week/formulas/R1_bot_like_editing.mfotl",
        "08bbe414f60071b80eb94913469f0a98f4e097be3bf7c5768ec0a216127f8374",
    );
    pub const WM_R2: InputRef = live(
        "progress_free_week/formulas/R2_move_war.mfotl",
        "a73cbb6b545fe44e83bf4b76605e0800f6a0d50034d84821a50232ede6ee63cb",
    );
    pub const WM_R3: InputRef = live(
        "progress_free_week/formulas/R3_delete_recreate.mfotl",
        "cdf16604f87c6924e960e2a997922666ce69ecc0e5a958a883adfee62a4694bb",
    );
    pub const WM_R4: InputRef = live(
        "progress_free_week/formulas/R4_crosswiki_burst.mfotl",
        "97f503c3ae94ca3065846dc40d9731415a71775e148961fda8b2fd4e39b5fa8f",
    );
    pub const WM_R5: InputRef = live(
        "open_loop_both_week/formulas/R6_block_evasion.mfotl",
        "3e28d8df2aacf2de42afbf628c1a2713cbf2e837842e386c1f209fe53b7ab351",
    );
    pub const WM_R6: InputRef = live(
        "open_loop_both_week/formulas/R7_patrol_latency.mfotl",
        "e3e6a031635f0b03ac19085a43db29c0b5f5e1a47581bd988adbd2a12a012fb8",
    );
    pub const WM_R7: InputRef = live(
        "open_loop_both_week/formulas/R8_mass_deletion.mfotl",
        "c5c9e0c0e6789ae4a9d3c0820d7e240c94a54b7b563e751cd75f50d7177d914d",
    );
    // Artifact formulas verify's matrix uses beyond R1-R7.
    pub const WM_D11: InputRef = live(
        "open_loop_both_week/formulas/D11_since_0_b_sustained.mfotl",
        "a144bf32f7de28de24d2b2f5fb6f1e464ef722a8325a473041bb87167bea0c6b",
    );
    pub const WM_D14: InputRef = live(
        "open_loop_both_week/formulas/D14_until_0_b_sustained.mfotl",
        "271eb02069fe3707b0299d0330ffdabb11fc3aca79d67f37e6c8eb69cd4a743f",
    );
    pub const WM_D17: InputRef = live(
        "open_loop_both_week/formulas/D17_negsince_block_24h.mfotl",
        "31b137d3725190fd4aab93b62119fdafde45f32d3a2db6f9cc29d3fcc0fa5adf",
    );
    pub const WM_D18: InputRef = live(
        "open_loop_both_week/formulas/D18_neguntil_patrol_before_delete.mfotl",
        "9162819fcdcf02c38ddf4ba19b5f4f5ea5c3428977b45df0bf5b64351a531f46",
    );

    /// The permuted Nokia excerpt (`<due>\t<line>`) as the artifact ships it:
    /// its 997 claims are spelled `>ELAPSED tp @ ts<`, at which TimelyMon
    /// stops with an error. The source of [`NOKIA_STREAM_ELAPSED_NO_TS`].
    pub const NOKIA_STREAM: InputRef =
        nokia("stream.prefixed", "a0bc0508d6e32addb0e2b4e2abaa0be94e28eed11ef087b349b70697dc46ab98");
    /// [`NOKIA_STREAM`] with ` @ <ts>` dropped from each of its 997 ELAPSED
    /// lines, every other byte unchanged: what the Nokia lanes and matrix
    /// entries read. Every claimed time point has a fact line with `ts=`
    /// before its claim, so no time point loses its timestamp.
    pub const NOKIA_STREAM_ELAPSED_NO_TS: InputRef = harness(
        "nokia_stream_elapsed_no_ts.prefixed",
        "00cbef0a9ff61d9fb72c35d87312d0939af25af8ccc761d49094a99d48d62588",
    );
    pub const NOKIA_SIG: InputRef =
        nokia("nokia.sig", "3072014afb0029e9c5c0a6beeedfa823f450a399f172be7465d48467fe2a9624");
    pub const NOKIA_N1: InputRef =
        nokia("policies/N1_copy.mfotl", "af8150a407022472fa847326b95150677db64c02fa28fb73384336f38e04813c");
    pub const NOKIA_N2: InputRef = nokia(
        "policies/N2_participant_returns.mfotl",
        "4c35d5cd694963c776bac5240ee9e46f8f75e692d5083a333149bf3b9e0aadc0",
    );
    pub const NOKIA_N3: InputRef =
        nokia("policies/N3_first_copy.mfotl", "d4ed3fe5c79d8fd5fa8c15387e3c0f6aa4dc9efe06f02fdb663866552f1aca69");
    pub const NOKIA_N4: InputRef =
        nokia("policies/N4_no_recopy.mfotl", "cbc6ae4d81f6771431fa68b814c997ee8d916fa0f07d33980786cb2f583192e8");
    pub const NOKIA_N5: InputRef =
        nokia("policies/N5_provenance.mfotl", "66c10ccb7ad8514b23bb70d5c19b5ec3419766c159cead69b918b9ece37fd660");
    pub const NOKIA_N6: InputRef = nokia(
        "policies/N6_participant_burst.mfotl",
        "b944b155357210d855d9eda1a2e85f41699404ddb3dc3c4edaaf2b12ef1fc534",
    );
    pub const NOKIA_N7: InputRef =
        nokia("policies/N7_fresh_insert.mfotl", "16e06637b7ff136da533bcc909fc6d9b6b2af061c11bea129b76b9a874372662");
    pub const NOKIA_N8: InputRef =
        nokia("policies/N8_fresh_copy.mfotl", "2e6002d03137a80b7e703e6e83dfe53861af7414cca81f8de384e633c8c971e1");

    /// Every agreed file, once.
    pub const ALL: [InputRef; 25] = [
        RC_1M, RC_A600_1M, RC_SIG, WM_R1, WM_R2, WM_R3, WM_R4, WM_R5, WM_R6, WM_R7, WM_D11, WM_D14, WM_D17, WM_D18,
        NOKIA_STREAM, NOKIA_STREAM_ELAPSED_NO_TS, NOKIA_SIG, NOKIA_N1, NOKIA_N2, NOKIA_N3, NOKIA_N4, NOKIA_N5,
        NOKIA_N6, NOKIA_N7, NOKIA_N8,
    ];
}

/// The SHA-256 of a file as 64 lowercase hex digits, by `/usr/bin/shasum -a 256`.
pub fn sha256_file(path: &Path) -> Result<String, String> {
    let out = Command::new("/usr/bin/shasum")
        .arg("-a")
        .arg("256")
        .arg(path)
        .output()
        .map_err(|e| format!("{}: cannot run /usr/bin/shasum: {e}", path.display()))?;
    if !out.status.success() {
        return Err(format!(
            "{}: shasum failed ({}): {}",
            path.display(),
            out.status,
            String::from_utf8_lossy(&out.stderr).trim()
        ));
    }
    let text = String::from_utf8_lossy(&out.stdout);
    match text.split_whitespace().next() {
        Some(digest) if is_sha256_hex(digest) => Ok(digest.to_string()),
        _ => Err(format!("{}: unexpected shasum output `{}`", path.display(), text.trim())),
    }
}

/// 64 lowercase hex digits.
pub fn is_sha256_hex(s: &str) -> bool {
    s.len() == 64 && s.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

fn check_file_digest(path: &Path, expected: &str) -> Result<(), String> {
    if !path.is_file() {
        return Err(format!("{}: missing (expected sha256 {expected})", path.display()));
    }
    let actual = sha256_file(path)?;
    if actual == expected {
        Ok(())
    } else {
        Err(format!("{}: sha256 expected {expected}, actual {actual}", path.display()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A file of the scratch directory of this test binary, removed on drop.
    struct ScratchFile(PathBuf);

    impl ScratchFile {
        fn with(name: &str, bytes: &[u8]) -> ScratchFile {
            let path = std::env::temp_dir().join(format!("timelymon_{}_{name}", std::process::id()));
            std::fs::write(&path, bytes).expect("temp file writes");
            ScratchFile(path)
        }
    }

    impl Drop for ScratchFile {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(&self.0);
        }
    }

    const ABC_SHA256: &str = "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad";

    #[test]
    fn digest_of_a_known_file() {
        let f = ScratchFile::with("abc", b"abc");
        assert_eq!(sha256_file(&f.0).unwrap(), ABC_SHA256);
        assert!(check_file_digest(&f.0, ABC_SHA256).is_ok());
    }

    #[test]
    fn a_mismatch_names_expected_and_actual() {
        let f = ScratchFile::with("abd", b"abd");
        let err = check_file_digest(&f.0, ABC_SHA256).unwrap_err();
        assert!(err.contains(&format!("expected {ABC_SHA256}")), "{err}");
        assert!(err.contains("actual "), "{err}");
        let missing = check_file_digest(Path::new("/nonexistent/timelymon/input"), ABC_SHA256);
        assert!(missing.unwrap_err().contains("missing"));
    }

    /// The catalogue names every file once, with a well-formed digest; where
    /// the root is present on this machine, the file is there.
    #[test]
    fn the_agreed_catalogue_names_each_file_once() {
        let files: std::collections::HashSet<(&str, &str)> =
            agreed::ALL.iter().map(|r| (r.root.env_var(), r.rel)).collect();
        assert_eq!(files.len(), agreed::ALL.len());
        for r in agreed::ALL {
            assert!(is_sha256_hex(r.sha256), "{}", r.rel);
            assert!(!r.root.dir().is_dir() || r.exists(), "{}: root present, file missing", r.path().display());
        }
    }

    /// The converted Nokia stream is the artifact's, line for line, but for
    /// the timestamp of each ELAPSED claim, and every claimed time point got
    /// that same timestamp from a fact line before its claim. Skipped when
    /// either file is absent.
    #[test]
    fn the_converted_nokia_stream_drops_only_claim_timestamps() {
        use crate::parser::csv_parser::{parser_extended_wrapper, ParserReturn};
        use crate::tools::prefixed::strip_due_prefix;
        let (source, copy) = (agreed::NOKIA_STREAM.path(), agreed::NOKIA_STREAM_ELAPSED_NO_TS.path());
        if !source.is_file() || !copy.is_file() {
            eprintln!("skipped: {} or {} not present", source.display(), copy.display());
            return;
        }
        let (source, copy) = (std::fs::read_to_string(source).unwrap(), std::fs::read_to_string(copy).unwrap());
        assert_eq!(source.lines().count(), copy.lines().count());
        // tp -> the timestamp the first fact line with `ts=` gave it
        let mut timestamps = std::collections::HashMap::new();
        let mut claims = 0;
        for (old, new) in source.lines().zip(copy.lines()) {
            match parser_extended_wrapper(strip_due_prefix(new)) {
                ParserReturn::Elapsed(tp) => {
                    let (head, ts) = old.rsplit_once(" @ ").expect("the source spells the claim with a timestamp");
                    assert_eq!(format!("{head}<"), new);
                    let ts: usize = ts.strip_suffix('<').and_then(|d| d.parse().ok()).expect("a claim timestamp");
                    assert_eq!(timestamps.get(&tp), Some(&ts), "tp {tp}: the claim's timestamp is not the one its fact line gave");
                    claims += 1;
                }
                ParserReturn::Data(tp, ts, _) => {
                    assert_eq!(old, new);
                    if let Some(ts) = ts {
                        timestamps.entry(tp).or_insert(ts);
                    }
                }
                other => panic!("unexpected line `{new}`: {other:?}"),
            }
        }
        assert_eq!(claims, 997);
    }

    #[test]
    fn roots_have_distinct_variables_and_absolute_defaults() {
        for root in Root::ALL {
            assert!(Path::new(root.default_dir()).is_absolute(), "{root:?}");
            assert!(root.dir().is_absolute() || std::env::var_os(root.env_var()).is_some());
        }
        let vars: std::collections::HashSet<&str> = Root::ALL.iter().map(|r| r.env_var()).collect();
        assert_eq!(vars.len(), Root::ALL.len());
        assert!(is_sha256_hex(ABC_SHA256) && !is_sha256_hex("ABC") && !is_sha256_hex(&"A".repeat(64)));
    }
}
