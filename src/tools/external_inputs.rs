//! The agreed inputs that live outside the repository: the Wikimedia formulas
//! and signature (`data/Wikimedia_stream/live`, gitignored, main checkout
//! only), the Wikimedia 1M-line excerpts (`rc_1M.log`, `rc_a600_1M.log`) and the
//! permuted Nokia excerpt of the TACAS artifact. Each reference names its root,
//! its path below the root and its SHA-256, so a run can prove it read the
//! agreed bytes. Nothing here copies a file.

use std::path::{Path, PathBuf};
use std::process::Command;

/// A directory that holds agreed inputs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Root {
    WikimediaLive,
    RcExcerpts,
    NokiaSynthetic,
}

impl Root {
    pub const ALL: [Root; 3] = [Root::WikimediaLive, Root::RcExcerpts, Root::NokiaSynthetic];

    /// The environment variable that overrides the default directory.
    pub fn env_var(self) -> &'static str {
        match self {
            Root::WikimediaLive => "TIMELYMON_WIKIMEDIA_LIVE",
            Root::RcExcerpts => "TIMELYMON_RC_EXCERPTS",
            Root::NokiaSynthetic => "TIMELYMON_NOKIA_SYNTHETIC",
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
        }
    }

    /// Env override first, else the default:
    /// TIMELYMON_WIKIMEDIA_LIVE  -> L
    /// TIMELYMON_RC_EXCERPTS     -> B
    /// TIMELYMON_NOKIA_SYNTHETIC -> N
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
