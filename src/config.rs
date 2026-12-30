use anyhow::{Context, Result, anyhow, ensure};
use serde::{Deserialize, Deserializer, de::Error};

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Ms(pub u64);
impl<'d> Deserialize<'d> for Ms {
    fn deserialize<D: Deserializer<'d>>(d: D) -> Result<Self, D::Error> {
        let s = String::deserialize(d)?;
        crate::sql::parse_duration_ms(&s).map(Ms).ok_or_else(|| D::Error::custom(format!("bad duration {s:?}")))
    }
}
impl Ms {
    pub fn get(self) -> std::time::Duration {
        std::time::Duration::from_millis(self.0)
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Size(pub u64);
impl<'d> Deserialize<'d> for Size {
    fn deserialize<D: Deserializer<'d>>(d: D) -> Result<Self, D::Error> {
        let s = String::deserialize(d)?;
        let n = s.find(|c: char| !c.is_ascii_digit()).unwrap_or(s.len());
        let unit = match s[n..].trim().trim_end_matches(['B', 'b']).to_uppercase().as_str() {
            "" => 1u64,
            "K" | "KI" => 1 << 10,
            "M" | "MI" => 1 << 20,
            "G" | "GI" => 1 << 30,
            _ => return Err(D::Error::custom(format!("bad size {s:?}"))),
        };
        s[..n].parse::<u64>().map(|v| Size(v * unit)).map_err(|_| D::Error::custom(format!("bad size {s:?}")))
    }
}

/// One address or a list of them.
#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(from = "OneOrMore")]
pub struct Addresses(pub Vec<String>);
#[derive(Deserialize)]
#[serde(untagged)]
enum OneOrMore {
    One(String),
    More(Vec<String>),
}
impl From<OneOrMore> for Addresses {
    fn from(a: OneOrMore) -> Self {
        Addresses(match a {
            OneOrMore::One(a) => vec![a],
            OneOrMore::More(a) => a,
        })
    }
}

macro_rules! section {
    ($name:ident { $($(#[$m:meta])* $f:ident : $t:ty = $d:expr),* $(,)? }) => {
        #[derive(Clone, Debug, Deserialize)]
        #[serde(default, deny_unknown_fields)]
        pub struct $name { $($(#[$m])* pub $f: $t,)* }
        impl Default for $name { fn default() -> Self { $name { $($f: $d,)* } } }
    };
}

const LISTEN: &str = "127.0.0.1:3307";

section!(Config {
    /// Name of the database behind the proxy. Proxies with the same name and prefix share cached results.
    cluster: String = "default".into(),
    listen: String = LISTEN.into(),
    threads: usize = 0,
    max_connections: usize = 10_000,
    backend: Backend = Backend::default(),
    tls: Tls = Tls::default(),
    cache: Cache = Cache::default(),
    prefetch: Prefetch = Prefetch::default(),
    pool: Pool = Pool::default(),
    fdb: Fdb = Fdb::default(),
    policy: Policy = Policy::default(),
    admin: Admin = Admin::default(),
    stats: Stats = Stats::default(),
    monitor: Monitor = Monitor::default(),
    reads: Reads = Reads::default(),
    quota: Quota = Quota::default(),
    tenants: Tenants = Tenants::default(),
    /// Several server groups in one process. Without any, the settings above describe the only one.
    group: Vec<Group> = vec![],
});

#[derive(Clone, Copy, Debug, Deserialize, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum BackendTls {
    Disabled,
    /// Encrypt when the server offers it, without checking its certificate (like the MySQL client default).
    Preferred,
    Required,
    /// Check the certificate against `ca` and the host name.
    Verify,
}

section!(Backend {
    address: Addresses = Addresses(vec!["127.0.0.1:3306".into()]),
    tls: BackendTls = BackendTls::Preferred,
    ca: Option<String> = None,
    connect_timeout: Ms = Ms(5_000),
});

// One server group: what is different from the settings outside of the groups.
section!(Group {
    name: String = String::new(),
    listen: String = String::new(),
    backend: Backend = Backend::default(),
    monitor: Option<Monitor> = None,
    reads: Reads = Reads::default(),
    prefetch: Option<Prefetch> = None,
    policy: Policy = Policy::default(),
    quota: Quota = Quota::default(),
    tenants: Tenants = Tenants::default(),
});

section!(Account { user: String = String::new(), password: String = String::new() });

section!(Monitor {
    /// An account that may look at the replication status. Needed for more than one server.
    user: Option<String> = None,
    password: String = String::new(),
    interval: Ms = Ms(1_000),
    /// Find the other servers of the group.
    discover: bool = true,
    /// Different accounts for some servers, by address.
    servers: std::collections::BTreeMap<String, Account> = Default::default(),
});

#[derive(Clone, Copy, Debug, Deserialize, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum NoReplica {
    Primary,
    Refuse,
}

section!(Reads {
    /// Sessions that connect here are placed on replicas.
    listen: Option<String> = None,
    /// Replicas further behind get no sessions.
    max_lag: Ms = Ms(10_000),
    /// If there is no usable replica.
    fallback: NoReplica = NoReplica::Primary,
    /// Results read from replicas may be given to all sessions. Their age includes the lag.
    share_results: bool = true,
});

section!(Quota {
    /// A part of cache.local_size for this group alone. Without it, the group shares the rest with others.
    local_size: Option<Size> = None,
    /// Limit in the shared cache.
    shared_size: Option<Size> = None,
    max_connections: Option<usize> = None,
});

#[derive(Clone, Copy, Debug, Deserialize, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum TenantBy {
    Group,
    User,
}

section!(Tenants {
    /// user: count the usage of every user, and apply quotas to each.
    by: TenantBy = TenantBy::Group,
    /// For every user. local_size is a limit here; no memory is set aside.
    quota: Quota = Quota::default(),
    /// Different values for some users.
    users: std::collections::BTreeMap<String, Quota> = Default::default(),
    /// Show this many users one by one in /metrics.
    metrics: usize = 50,
});

impl Tenants {
    pub fn quota_of(&self, user: &str) -> Quota {
        let (d, Some(u)) = (&self.quota, self.users.get(user)) else { return self.quota.clone() };
        Quota {
            local_size: u.local_size.or(d.local_size),
            shared_size: u.shared_size.or(d.shared_size),
            max_connections: u.max_connections.or(d.max_connections),
        }
    }
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum TlsMode {
    Off,
    /// Offer TLS. Without `cert` and `key` a self-signed certificate is made at start.
    On,
}
section!(Tls {
    mode: TlsMode = TlsMode::On,
    cert: Option<String> = None,
    key: Option<String> = None,
});

section!(Cache {
    local_size: Size = Size(256 << 20),
    /// Larger results are passed through and never cached.
    max_result: Size = Size(4 << 20),
    /// How long a client waits for an identical query of another client before it runs its own.
    coalesce_timeout: Ms = Ms(60_000),
    /// Waiting clients that have to run the query themselves after all: how many at the same time. 0 = no limit.
    max_same_query: usize = 32,
    /// A session never gets a cached result older than its own last write to one of the tables.
    read_your_writes: bool = true,
    in_transaction: crate::policy::InTransaction = crate::policy::InTransaction::Never,
});

section!(Prefetch {
    enabled: bool = true,
    /// A result is refreshed ahead of time if it was used at least this often since it was stored.
    min_hits: u32 = 2,
    /// After this long, let it expire once so a client runs the query with its own current privileges.
    max_age: Ms = Ms(600_000),
    concurrency: usize = 8,
    /// An idle client connection may be borrowed for queries that took up to this long.
    borrow_max: Ms = Ms(250),
    /// Optional account used to run refreshes on dedicated connections.
    user: Option<String> = None,
    password: Option<String> = None,
});

section!(Pool { enabled: bool = false, max_idle: usize = 100, idle_timeout: Ms = Ms(60_000) });

section!(Fdb {
    /// Set to enable FoundationDB for shared state (rules, flushes, statistics).
    cluster_file: Option<String> = None,
    prefix: String = "funcache".into(),
    /// Also keep results there.
    cache: bool = true,
    /// Use a separate FoundationDB cluster for results.
    cache_cluster_file: Option<String> = None,
    max_size: Size = Size(1 << 30),
    /// Results with a shorter TTL stay local.
    min_ttl: Ms = Ms(1_000),
    /// Give up on the shared cache and ask the server after this long.
    timeout: Ms = Ms(500),
});

section!(Policy {
    /// Without FoundationDB: where rules are kept. With it: imported once, when no rules exist yet.
    file: Option<String> = None,
});

section!(Admin {
    listen: String = "127.0.0.1:3380".into(),
    token: Option<String> = None,
});

section!(Stats {
    /// Measure response times.
    timing: bool = true,
    /// Follow one statement in this many to find out which queries are worth caching, and with which TTL. 0 = off.
    sample: u64 = 8,
    /// Keep the numbers of the last 24 hours in memory, for `funcache report --since`.
    history: bool = true,
    /// Show this many query patterns one by one in /metrics.
    metrics_queries: usize = 20,
});

impl Config {
    pub fn load(path: &str) -> Result<Self> {
        let t = std::fs::read_to_string(path).with_context(|| format!("reading {path}"))?;
        let c: Config = toml::from_str(&t).map_err(|e| anyhow!("{path}: {e}"))?;
        c.check()?;
        Ok(c)
    }
    /// The settings of each server group.
    pub fn groups(&self) -> Vec<Config> {
        if self.group.is_empty() {
            return vec![self.clone()];
        }
        let one = |g: &Group| Config {
            cluster: g.name.clone(),
            listen: g.listen.clone(),
            backend: g.backend.clone(),
            monitor: g.monitor.clone().unwrap_or(self.monitor.clone()),
            reads: g.reads.clone(),
            prefetch: g.prefetch.clone().unwrap_or(self.prefetch.clone()),
            policy: g.policy.clone(),
            quota: g.quota.clone(),
            tenants: g.tenants.clone(),
            group: vec![],
            ..self.clone()
        };
        self.group.iter().map(one).collect()
    }

    fn check(&self) -> Result<()> {
        let mut names = std::collections::HashSet::new();
        let mut reserved = 0;
        let groups = self.groups();
        for g in &groups {
            let ok = !g.cluster.is_empty() && g.cluster.chars().all(|c| c.is_ascii_alphanumeric() || "-_.".contains(c));
            ensure!(ok, "name of a cluster or group: letters, digits, '-', '_' and '.', not {:?}", g.cluster);
            ensure!(names.insert(g.cluster.clone()), "two groups are called {}", g.cluster);
            ensure!(!g.listen.is_empty(), "group {}: set listen", g.cluster);
            g.check_group().with_context(|| format!("group {}", g.cluster))?;
            reserved += g.quota.local_size.map_or(0, |s| s.0);
        }
        if !self.group.is_empty() {
            let d = Config::default();
            ensure!(
                self.listen == d.listen
                    && self.cluster == d.cluster
                    && self.backend.address == d.backend.address
                    && self.reads.listen.is_none()
                    && self.tenants.by == d.tenants.by,
                "with groups, set listen, name, backend, reads and tenants in each group"
            );
        }
        let common = groups.iter().any(|g| g.quota.local_size.is_none());
        ensure!(
            reserved + if common { 1 << 20 } else { 0 } <= self.cache.local_size.0.max(1 << 20) || reserved == 0,
            "the groups' quota.local_size together must fit into cache.local_size, and leave something for groups without"
        );
        ensure!(self.cache.local_size.0 >= 1 << 20, "cache.local_size: at least 1MB");
        ensure!(self.stats.sample < 1 << 32, "stats.sample is too large");
        ensure!(self.tls.cert.is_some() == self.tls.key.is_some(), "tls: set both cert and key");
        ensure!(self.cache.max_result.0 <= 8 << 20, "cache.max_result: at most 8MB (one FoundationDB transaction)");
        ensure!(!self.fdb.prefix.is_empty() && !self.fdb.prefix.contains('/'), "fdb.prefix: not empty, no '/'");
        let local = self.admin.listen.starts_with("127.")
            || self.admin.listen.starts_with("[::1]")
            || self.admin.listen.starts_with("localhost");
        ensure!(
            local || self.admin.token.is_some(),
            "admin.token is required when admin.listen is not a local address"
        );
        Ok(())
    }

    fn check_group(&self) -> Result<()> {
        ensure!(
            self.prefetch.user.is_some() == self.prefetch.password.is_some(),
            "prefetch: set both user and password"
        );
        let t = &self.tenants;
        let q = &t.quota;
        let none = q.local_size.is_none() && q.shared_size.is_none() && q.max_connections.is_none();
        ensure!(t.by == TenantBy::User || none && t.users.is_empty(), "tenants: quotas for users need by = \"user\"");
        let n = self.backend.address.0.len();
        ensure!(n > 0, "backend.address: no server");
        ensure!(self.monitor.interval.0 >= 100, "monitor.interval: at least 100ms");
        ensure!(
            self.monitor.user.is_some() || n == 1,
            "several servers need monitor.user, to find out which one is the primary"
        );
        ensure!(
            self.monitor.user.is_some() || self.reads.listen.is_none(),
            "reads.listen needs monitor.user, to find the replicas and how far they are behind"
        );
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn example_shows_the_defaults() {
        let c: Config = toml::from_str(include_str!("../funcache.example.toml")).unwrap();
        c.check().unwrap();
        assert_eq!(format!("{c:?}"), format!("{:?}", Config::default()));
    }
    #[test]
    fn unsafe_settings_are_refused() {
        let c: Config = toml::from_str("[admin]\nlisten = \"0.0.0.0:3380\"").unwrap();
        assert!(c.check().is_err());
        assert!(toml::from_str::<Config>("[cache]\nlocal_sise = \"1GB\"").is_err());
        let small = |s: &str| toml::from_str::<Config>(&format!("cache.local_size = \"{s}\"")).unwrap().check();
        assert!(small("0").is_err() && small("1000KB").is_err() && small("1MB").is_ok());
    }
    #[test]
    fn groups() {
        let ok = |s: &str| {
            toml::from_str::<Config>(s)
                .map_err(|e| e.to_string())
                .and_then(|c| c.check().map(|_| c).map_err(|e| format!("{e:#}")))
        };
        let two = "[monitor]\nuser = \"m\"\n[[group]]\nname = \"a\"\nlisten = \":1\"\n[group.quota]\nlocal_size = \"64MB\"\n\
                   [[group]]\nname = \"b\"\nlisten = \":2\"\n[group.backend]\naddress = [\"x:1\", \"y:1\"]\n";
        let g = ok(two).unwrap().groups();
        assert_eq!((g[0].cluster.as_str(), g[1].backend.address.0.len()), ("a", 2));
        assert_eq!(g[1].monitor.user.as_deref(), Some("m"));
        assert!(ok(&two.replace("\"b\"", "\"a\"")).unwrap_err().contains("two groups"));
        assert!(ok(&two.replace("user = \"m\"", "")).unwrap_err().contains("monitor.user"));
        assert!(ok(&two.replace("64MB", "256MB")).unwrap_err().contains("local_size"));
        assert!(ok(&format!("listen = \":3\"\n{two}")).unwrap_err().contains("in each group"));
        assert_eq!(ok("").unwrap().groups().len(), 1);
        assert!(ok("[tenants.quota]\nmax_connections = 5").unwrap_err().contains("by ="));
        let t = ok(
            "[tenants]\nby = \"user\"\n[tenants.quota]\nmax_connections = 5\n[tenants.users.x]\nlocal_size = \"1MB\"",
        );
        let q = t.unwrap().tenants.quota_of("x");
        assert_eq!((q.max_connections, q.local_size.unwrap().0), (Some(5), 1 << 20));
    }
}
