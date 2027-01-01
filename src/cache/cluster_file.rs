//! The client library of FoundationDB writes into its cluster file when the coordinators change. Where the given file must
//! stay as it is, or cannot be written to, the library gets a copy.

use anyhow::{Context, Result};
use std::path::PathBuf;
use std::time::Duration;

pub struct Copy {
    given: PathBuf,
    /// For the library.
    copy: PathBuf,
    /// What the given file said when it was copied last.
    source: PathBuf,
}

impl Copy {
    pub fn new(given: &str, dir: &str) -> Self {
        let in_dir = |n: &str| PathBuf::from(dir).join(n);
        Copy { given: given.into(), copy: in_dir("fdb.cluster"), source: in_dir("fdb.cluster.given") }
    }
    pub fn path(&self) -> String {
        self.copy.to_string_lossy().into_owned()
    }

    /// Copy the file if it is another one than last time. Otherwise the copy may know more than it. Returns whether.
    pub fn update(&self) -> Result<bool> {
        let now = std::fs::read(&self.given).with_context(|| format!("reading {}", self.given.display()))?;
        if self.copy.exists() && std::fs::read(&self.source).is_ok_and(|old| old == now) {
            return Ok(false);
        }
        anyhow::ensure!(!now.is_empty(), "{} is empty", self.given.display());
        if let Some(d) = self.copy.parent() {
            std::fs::create_dir_all(d).with_context(|| format!("creating {}", d.display()))?;
        }
        // In this order: after a crash in between, it is copied again.
        for to in [&self.copy, &self.source] {
            let new = to.with_extension("new");
            std::fs::write(&new, &now).with_context(|| format!("writing {}", new.display()))?;
            std::fs::rename(&new, to)?;
        }
        Ok(true)
    }

    /// The library looks at its file again when it reaches no coordinator that it knows.
    pub async fn follow(self) {
        loop {
            tokio::time::sleep(Duration::from_secs(10)).await;
            match self.update() {
                Ok(true) => tracing::info!("{} has changed and was copied", self.given.display()),
                Ok(false) => {}
                Err(e) => tracing::debug!("cluster file: {e:#}"),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn copies_only_news() {
        let d = std::env::temp_dir().join(format!("funcache-cluster-{}", std::process::id()));
        std::fs::create_dir_all(&d).unwrap();
        let (given, dir) = (d.join("given"), d.join("state"));
        std::fs::write(&given, "a:b@1").unwrap();
        let c = Copy::new(given.to_str().unwrap(), dir.to_str().unwrap());
        let read = || std::fs::read_to_string(c.path()).unwrap();
        assert!(c.update().unwrap());
        // The library has learned of other coordinators: that stays, also after a restart.
        std::fs::write(c.path(), "a:b@2").unwrap();
        assert!(!c.update().unwrap() && read() == "a:b@2");
        std::fs::write(&given, "a:b@3").unwrap();
        assert!(c.update().unwrap() && read() == "a:b@3");
        std::fs::remove_dir_all(d).unwrap();
    }
}
