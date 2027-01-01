//! The client library of FoundationDB writes into its cluster file when the coordinators change. Where the given file must
//! stay as it is, or cannot be written to, the library gets a copy.

use anyhow::{Context, Result};
use std::path::PathBuf;
use std::time::Duration;

/// What the library can work with: `description:id@host:port,...`. Somebody may make the file first and fill it in later.
pub fn usable(text: &str) -> Result<()> {
    let line = text.lines().map(str::trim).find(|l| !l.is_empty() && !l.starts_with('#')).context("is empty")?;
    let whole = |l: &str| {
        let (name, servers) = l.split_once('@')?;
        let (description, id) = name.split_once(':')?;
        let port = |s: &str| {
            let s = s.trim().trim_end_matches(":tls").trim_end_matches("(fromHostname)");
            s.rsplit_once(':').is_some_and(|(h, p)| !h.is_empty() && p.parse::<u16>().is_ok_and(|p| p > 0))
        };
        Some(!description.is_empty() && !id.is_empty() && servers.split(',').all(port))
    };
    anyhow::ensure!(whole(line) == Some(true), "is incomplete: expected description:id@address:port");
    Ok(())
}
/// Is there a cluster file that can be used?
pub fn look(path: &str) -> Result<()> {
    let text = std::fs::read_to_string(path).with_context(|| format!("no cluster file at {path} yet"))?;
    usable(&text).map_err(|e| anyhow::anyhow!("{path} {e}"))
}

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
        usable(&String::from_utf8_lossy(&now)).map_err(|e| anyhow::anyhow!("{} {e}", self.given.display()))?;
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
    fn only_whole_files() {
        for t in ["a:b@1.2.3.4:4500", "# c\n\nd:x@h-1.svc:4501:tls,[::1]:4500\n", "a:b@1.2.3.4:4500(fromHostname)"] {
            usable(t).unwrap();
        }
        for t in ["", " \n", "# only this\n", "a:b", "a:b@", "a:b@h", "a:b@h:", ":b@h:1", "a:@h:1", "a:b@h:1,", "a@h:1"]
        {
            assert!(usable(t).is_err(), "{t:?}");
        }
    }
    #[test]
    fn copies_only_news() {
        let d = std::env::temp_dir().join(format!("funcache-cluster-{}", std::process::id()));
        std::fs::create_dir_all(&d).unwrap();
        let (given, dir) = (d.join("given"), d.join("state"));
        std::fs::write(&given, "a:b@h:1").unwrap();
        let c = Copy::new(given.to_str().unwrap(), dir.to_str().unwrap());
        let read = || std::fs::read_to_string(c.path()).unwrap();
        assert!(c.update().unwrap());
        // The library has learned of other coordinators: that stays, also after a restart.
        std::fs::write(c.path(), "a:b@h:2").unwrap();
        assert!(!c.update().unwrap() && read() == "a:b@h:2");
        std::fs::write(&given, "a:b@h:3").unwrap();
        assert!(c.update().unwrap() && read() == "a:b@h:3");
        std::fs::remove_dir_all(d).unwrap();
    }
}
