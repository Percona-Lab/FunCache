//! Accounts and tokens whose values are in the configuration, or in files that may change at any time: whoever replaces
//! a password need not restart FunCache. Files are read before each use; links that point elsewhere need no care then.

use crate::config::Config;
use anyhow::{Context, Result, ensure};
use parking_lot::Mutex;
use std::collections::HashMap;

#[derive(Clone, PartialEq, Eq, Hash)]
pub enum Source {
    Text(String),
    File(String),
}

/// What files had in them when they could be read last. A file is away for a moment when something replaces it badly.
static READ: Mutex<Option<HashMap<String, String>>> = Mutex::new(None);
type Account = (String, String);
/// The account with which a login worked last, by where it comes from.
static WORKED: Mutex<Option<HashMap<(Source, Source), Account>>> = Mutex::new(None);

impl Source {
    /// From a setting and the same with `_file`. None = neither is there.
    pub fn of(text: &Option<String>, file: &Option<String>) -> Option<Self> {
        file.clone().map(Source::File).or_else(|| text.clone().map(Source::Text))
    }

    pub fn get(&self) -> Result<String> {
        let path = match self {
            Source::Text(t) => return Ok(t.clone()),
            Source::File(p) => p,
        };
        let now = std::fs::read_to_string(path);
        let mut all = READ.lock();
        let all = all.get_or_insert_default();
        match now {
            Ok(mut t) => {
                if t.ends_with('\n') {
                    t.pop();
                    if t.ends_with('\r') {
                        t.pop();
                    }
                }
                all.insert(path.clone(), t.clone());
                Ok(t)
            }
            Err(e) => match all.get(path) {
                Some(t) => Ok(t.clone()),
                None => Err(e).with_context(|| format!("reading {path}")),
            },
        }
    }

    /// Is this one of the tokens? A file can have several, one in each line, so that an old one works until all know
    /// the new one.
    pub fn has_token(&self, given: &str) -> bool {
        let given = blake3::hash(given.as_bytes());
        // Hashes, so that the time it takes says nothing about the token.
        let same = |t: &str| !t.is_empty() && blake3::hash(t.as_bytes()) == given;
        match self {
            Source::Text(t) => same(t),
            Source::File(_) => self.get().is_ok_and(|t| t.lines().any(|l| same(l.trim_end_matches('\r')))),
        }
    }
}

/// An account for connections of our own.
#[derive(Clone, PartialEq)]
pub struct Login {
    pub user: Source,
    pub password: Source,
}

impl Login {
    pub fn text(user: &str, password: &str) -> Self {
        Login { user: Source::Text(user.into()), password: Source::Text(password.into()) }
    }
    /// From the four settings. None = no user.
    pub fn of(u: &Option<String>, uf: &Option<String>, p: &str, pf: &Option<String>) -> Option<Self> {
        let password = Source::of(&Some(p.into()), pf)?;
        Some(Login { user: Source::of(u, uf)?, password })
    }

    /// The name, or nothing while it is not known.
    pub fn name(&self) -> String {
        self.user.get().unwrap_or_default()
    }

    /// For `log_in!`.
    pub fn tries(&self) -> Result<Tries> {
        Ok(Tries { now: (self.user.get()?, self.password.get()?), of: self.clone(), first: None })
    }

    fn files(&self) -> String {
        let of = |s: &Source| if let Source::File(p) = s { Some(p.clone()) } else { None };
        [of(&self.user), of(&self.password)].into_iter().flatten().collect::<Vec<_>>().join(" and ")
    }
}

/// A secret and the account in the database never change at the same moment: while the new one does not work, the one
/// that worked before may.
pub struct Tries {
    of: Login,
    pub now: Account,
    /// Why the new one does not work, while the old one is tried.
    first: Option<anyhow::Error>,
}
impl Tries {
    pub fn worked(self) {
        if let Some(e) = self.first {
            let files = self.of.files();
            tracing::warn!("the changed account from {files} does not work yet, the previous one does: {e:#}");
        } else if !self.of.files().is_empty() {
            WORKED.lock().get_or_insert_default().insert((self.of.user, self.of.password), self.now);
        }
    }
    /// Ok = try again with what is in `now`.
    pub fn failed(&mut self, e: anyhow::Error) -> Result<()> {
        if let Some(first) = self.first.take() {
            return Err(first);
        }
        let key = (self.of.user.clone(), self.of.password.clone());
        let old = WORKED.lock().as_ref().and_then(|w| w.get(&key).cloned()).filter(|o| *o != self.now);
        let Some(old) = old else { return Err(e) };
        self.now = old;
        self.first = Some(e);
        Ok(())
    }
}

/// Log in with an account: `log_in!(login, |user, password| ...)`, where the dots make a `Result`.
#[macro_export]
macro_rules! log_in {
    ($login:expr, |$u:ident, $p:ident| $go:expr) => {{
        let mut tries = $login.tries()?;
        loop {
            let r = {
                let ($u, $p) = (tries.now.0.as_str(), tries.now.1.as_str());
                $go
            };
            match r {
                Ok(x) => {
                    tries.worked();
                    break Ok(x);
                }
                Err(e) => {
                    if let Err(e) = tries.failed(e) {
                        break Err(e);
                    }
                }
            }
        }
    }};
}

/// All files with secrets, by the name of the setting.
pub fn files(cfg: &Config) -> Vec<(String, String)> {
    let mut all = vec![];
    let mut one = |name: String, file: &Option<String>| all.extend(file.clone().map(|f| (name, f)));
    one("admin.token_file".into(), &cfg.admin.token_file);
    one("admin.read_token_file".into(), &cfg.admin.read_token_file);
    for g in cfg.groups() {
        let n = |s: &str| if cfg.group.is_empty() { s.to_string() } else { format!("group {}: {s}", g.cluster) };
        let (m, i, p, c) = (&g.monitor, &g.invalidation, &g.prefetch, &g.mirror);
        for (section, user, password) in [
            ("monitor", &m.user_file, &m.password_file),
            ("invalidation", &i.user_file, &i.password_file),
            ("prefetch", &p.user_file, &p.password_file),
            ("mirror", &c.user_file, &c.password_file),
        ] {
            one(n(&format!("{section}.user_file")), user);
            one(n(&format!("{section}.password_file")), password);
        }
        for (s, a) in &m.servers {
            one(n(&format!("monitor.servers.{s:?}.user_file")), &a.user_file);
            one(n(&format!("monitor.servers.{s:?}.password_file")), &a.password_file);
        }
    }
    all
}

/// At the start: both forms of a setting make no sense, and a file that is not there is a mistake.
pub fn check(cfg: &Config) -> Result<()> {
    let one = |name: &str, text: bool, file: &Option<String>| -> Result<()> {
        let Some(f) = file else { return Ok(()) };
        ensure!(!text, "{name} and {name}_file: set only one of them");
        Source::File(f.clone()).get().with_context(|| format!("{name}_file"))?;
        Ok(())
    };
    let a = &cfg.admin;
    one("admin.token", a.token.is_some(), &a.token_file)?;
    one("admin.read_token", a.read_token.is_some(), &a.read_token_file)?;
    for g in cfg.groups() {
        let (m, i, p, c) = (&g.monitor, &g.invalidation, &g.prefetch, &g.mirror);
        let in_group = || {
            one("monitor.user", m.user.is_some(), &m.user_file)?;
            one("monitor.password", !m.password.is_empty(), &m.password_file)?;
            for (s, a) in &m.servers {
                one(&format!("monitor.servers.{s:?}.user"), !a.user.is_empty(), &a.user_file)?;
                one(&format!("monitor.servers.{s:?}.password"), !a.password.is_empty(), &a.password_file)?;
            }
            one("invalidation.user", i.user.is_some(), &i.user_file)?;
            one("invalidation.password", !i.password.is_empty(), &i.password_file)?;
            one("prefetch.user", p.user.is_some(), &p.user_file)?;
            one("prefetch.password", p.password.is_some(), &p.password_file)?;
            one("mirror.user", !c.user.is_empty(), &c.user_file)?;
            one("mirror.password", !c.password.is_empty(), &c.password_file)
        };
        in_group().with_context(|| format!("group {}", g.cluster))?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn file(name: &str, text: &str) -> String {
        let p = std::env::temp_dir().join(format!("funcache-{}-{name}", std::process::id()));
        std::fs::write(&p, text).unwrap();
        p.to_str().unwrap().into()
    }

    #[test]
    fn tokens() {
        let p = file("tokens", "old\n\nnew\n");
        let s = Source::File(p.clone());
        assert!(s.has_token("old") && s.has_token("new") && !s.has_token("") && !s.has_token("old\n\nnew"));
        // An empty file lets nobody in.
        std::fs::write(&p, "").unwrap();
        assert!(!s.has_token("") && !s.has_token("old"));
        std::fs::remove_file(p).unwrap();
        assert!(!Source::Text(String::new()).has_token(""));
    }

    #[test]
    fn rotation() {
        let (u, p) = (file("user", "u1\n"), file("pw", "a\n\n"));
        let l = Login { user: Source::File(u.clone()), password: Source::File(p.clone()) };
        // Only one line end goes.
        let server = Mutex::new(("u1".to_string(), "a\n".to_string()));
        let go = || {
            log_in!(l, |u, p| {
                let same = *server.lock() == (u.to_string(), p.to_string());
                if same { Ok(u.to_string()) } else { Err(anyhow::anyhow!("no")) }
            })
        };
        assert_eq!(go().unwrap(), "u1");
        // The secret changes first: the old one goes on.
        std::fs::write(&u, "u2").unwrap();
        std::fs::write(&p, "b\r\n").unwrap();
        assert_eq!(go().unwrap(), "u1");
        *server.lock() = ("u2".into(), "b".into());
        assert_eq!(go().unwrap(), "u2");
        // Away for a moment.
        std::fs::remove_file(&p).unwrap();
        assert_eq!(go().unwrap(), "u2");
        *server.lock() = ("u3".into(), "c".into());
        assert!(go().is_err());
        std::fs::remove_file(u).unwrap();
    }
}
