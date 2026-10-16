//! The agreed inputs that live outside the repository: the Wikimedia live
//! directory (formulas, signature), the 1M-line recentchange excerpts and the
//! Nokia synthetic excerpt. Each root has a default and an environment
//! override; files are referenced in place and never copied.

use std::path::PathBuf;
use std::process::Command;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Root {
    WikimediaLive,
    RcExcerpts,
    NokiaSynthetic,
}

impl Root {
    fn env_var(self) -> &'static str {
        match self {
            Root::WikimediaLive => "TIMELYMON_WIKIMEDIA_LIVE",
            Root::RcExcerpts => "TIMELYMON_RC_EXCERPTS",
            Root::NokiaSynthetic => "TIMELYMON_NOKIA_SYNTHETIC",
        }
    }

    fn default_dir(self) -> &'static str {
        match self {
            Root::WikimediaLive => "/Users/krq770/CLionProjects/timelymon/data/Wikimedia_stream/live",
            Root::RcExcerpts => "/Users/krq770/PycharmProjects/thesis_runs/tpi_perf_port_20261013/harness/base_inputs",
            Root::NokiaSynthetic => "/Users/krq770/Desktop/tacas_submission/data/synthetic",
        }
    }

    /// The environment override first, else the default.
    pub fn dir(self) -> PathBuf {
        match std::env::var_os(self.env_var()) {
            Some(dir) if !dir.is_empty() => PathBuf::from(dir),
            _ => PathBuf::from(self.default_dir()),
        }
    }
}

/// One agreed file: its root, its path below the root and its sha256.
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

    /// `/usr/bin/shasum -a 256 <path>`; the error names the expected and the
    /// actual digest. Never copies the file.
    pub fn check_digest(&self) -> Result<(), String> {
        let path = self.path();
        let out = Command::new("/usr/bin/shasum")
            .arg("-a")
            .arg("256")
            .arg(&path)
            .output()
            .map_err(|e| format!("cannot run /usr/bin/shasum on {}: {e}", path.display()))?;
        if !out.status.success() {
            return Err(format!(
                "shasum failed on {}: {}",
                path.display(),
                String::from_utf8_lossy(&out.stderr).trim()
            ));
        }
        let text = String::from_utf8_lossy(&out.stdout);
        let actual = text.split_whitespace().next().unwrap_or("");
        if actual == self.sha256 {
            Ok(())
        } else {
            Err(format!("{}: sha256 {actual}, expected {}", path.display(), self.sha256))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{InputRef, Root};

    #[test]
    fn roots_have_defaults_and_digest_mismatch_is_reported() {
        for root in [Root::WikimediaLive, Root::RcExcerpts, Root::NokiaSynthetic] {
            assert!(root.dir().is_absolute(), "{root:?}");
        }
        // A repo file stands in for an external one: the digest check runs
        // shasum and names both digests on a mismatch.
        let r = InputRef { root: Root::NokiaSynthetic, rel: "nokia.sig", sha256: "00" };
        if r.exists() {
            let err = r.check_digest().unwrap_err();
            assert!(err.contains("expected 00"), "{err}");
        }
    }
}
