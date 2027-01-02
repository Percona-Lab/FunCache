use crate::mysql::packed::Method;
use crate::mysql::wire::cap;
use crate::net::{Network, is_path};
use crate::secrets::{Login, Source};
use anyhow::{Context, Result, anyhow, ensure};
use serde::{Deserialize, Deserializer, Serialize, Serializer, de::Error};
use std::collections::BTreeMap;

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Ms(pub u64);
impl<'d> Deserialize<'d> for Ms {
    fn deserialize<D: Deserializer<'d>>(d: D) -> Result<Self, D::Error> {
        let s = String::deserialize(d)?;
        crate::sql::parse_duration_ms(&s).map(Ms).ok_or_else(|| D::Error::custom(format!("bad duration {s:?}")))
    }
}
impl Serialize for Ms {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&crate::policy::duration(self.0))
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
impl Serialize for Size {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        let (n, unit) = [(30, "GB"), (20, "MB"), (10, "KB")]
            .into_iter()
            .find(|(b, _)| self.0 > 0 && self.0.trailing_zeros() >= *b)
            .map_or((self.0, ""), |(b, u)| (self.0 >> b, u));
        s.serialize_str(&format!("{n}{unit}"))
    }
}

/// How much memory the whole process may use.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Limit {
    /// What the container may use.
    Auto,
    Size(Size),
}
impl<'d> Deserialize<'d> for Limit {
    fn deserialize<D: Deserializer<'d>>(d: D) -> Result<Self, D::Error> {
        let s = String::deserialize(d)?;
        if s == "auto" {
            return Ok(Limit::Auto);
        }
        Size::deserialize(serde::de::value::StringDeserializer::new(s)).map(Limit::Size)
    }
}

/// One address or a list of them.
#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
#[serde(from = "OneOrMore")]
pub struct Addresses(pub Vec<String>);
impl std::fmt::Display for Addresses {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0.join(", "))
    }
}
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

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum Protocol {
    /// Also MariaDB.
    Mysql,
    /// Experimental.
    Postgresql,
    /// Experimental.
    Mongodb,
}

section!(Config {
    /// Of this process, for people. Default: that of the host.
    name: Option<String> = None,
    /// Name of the database behind the proxy. Proxies with the same name and prefix share cached results.
    cluster: String = "default".into(),
    protocol: Protocol = Protocol::Mysql,
    listen: Addresses = Addresses(vec![LISTEN.into()]),
    /// Look at this file every so often, and apply what has changed. 0 = only when asked.
    reload_interval: Ms = Ms(0),
    /// Work without the groups that have a mistake, instead of not starting, or not using a changed file.
    /// Also on the command line and in the environment, as everything should be that says how to deal with this file:
    /// an older version, which may read the same file, refuses a setting that it does not know.
    skip_invalid_groups: bool = false,
    /// Of the Unix sockets among them.
    socket_mode: String = "0777".into(),
    /// Load balancers in front of the proxy, which may say who the client is.
    proxy_protocol_from: Vec<Network> = vec![],
    /// Offered to clients.
    compression: Vec<Compression> = vec![Compression::Zstd, Compression::Zlib],
    /// For zlib. With zstd, clients say it.
    compression_level: u8 = 3,
    threads: usize = 0,
    max_connections: usize = 10_000,
    /// Older ones end when they are idle and not in a transaction. 0 = never.
    connection_max_age: Ms = Ms(0),
    backend: Backend = Backend::default(),
    tls: Tls = Tls::default(),
    memory: Memory = Memory::default(),
    cache: Cache = Cache::default(),
    prefetch: Prefetch = Prefetch::default(),
    pool: Pool = Pool::default(),
    fdb: Fdb = Fdb::default(),
    shared: Shared = Shared::default(),
    node: Node = Node::default(),
    policy: Policy = Policy::default(),
    admin: Admin = Admin::default(),
    health: Health = Health::default(),
    shutdown: Shutdown = Shutdown::default(),
    stats: Stats = Stats::default(),
    monitor: Monitor = Monitor::default(),
    invalidation: Invalidation = Invalidation::default(),
    reads: Reads = Reads::default(),
    mirror: Mirror = Mirror::default(),
    /// Of the whole group.
    quota: Quota = Quota::default(),
    /// Of every user in it. local_size is a limit here; no memory is set aside.
    user_quota: Quota = Quota::default(),
    /// Different values for some users.
    user_quotas: BTreeMap<String, Quota> = Default::default(),
    /// Set by `groups()`.
    users: Vec<String> = vec![],
    live_rules: Option<LiveRules> = None,
    /// Several server groups in one process. Without any, the settings above describe the only one.
    #[serde(deserialize_with = "groups")]
    group: Vec<Group> = vec![],
});

#[derive(Clone, Copy, Debug, Deserialize, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum Compression {
    Zstd,
    Zlib,
}

impl Compression {
    pub fn cap(self) -> u32 {
        if self == Compression::Zstd { cap::ZSTD } else { cap::COMPRESS }
    }
    pub fn method(self, level: u8) -> Method {
        if self == Compression::Zstd { Method::Zstd(level.into()) } else { Method::Zlib(level.into()) }
    }
}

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
    /// Let clients with TLS send passwords as they are (PAM, LDAP) although the server is reached without.
    cleartext_logins: bool = false,
    connect_timeout: Ms = Ms(5_000),
    source: Vec<std::net::IpAddr> = vec![],
    /// Tell the server who the client is.
    proxy_protocol: bool = false,
    /// Used if the server has it; the first of them that does.
    compression: Vec<Compression> = vec![],
    compression_level: u8 = 3,
    writer: Writer = Writer::Keep,
});

/// If several servers could take the writes, such as nodes of Galera.
#[derive(Clone, Copy, Debug, PartialEq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Writer {
    /// The same as long as it can be used; with FoundationDB, the same for all proxies.
    Keep,
    /// Always the first one of `address` that can be used.
    First,
}

// One server group: what is different from the settings outside of the groups.
/// May rules be changed while FunCache runs, other than by their owners?
#[derive(Clone, Copy, Debug, Deserialize, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum LiveRules {
    Allow,
    /// Only emergencies: to suspend a group or user, and to block a query.
    Deny,
}

section!(Group {
    name: String = String::new(),
    protocol: Protocol = Protocol::Mysql,
    listen: Addresses = Addresses::default(),
    /// Only these users belong to the group, so that groups can share a port.
    users: Vec<String> = vec![],
    backend: Backend = Backend::default(),
    monitor: Option<Monitor> = None,
    invalidation: Option<Invalidation> = None,
    reads: Reads = Reads::default(),
    mirror: Mirror = Mirror::default(),
    prefetch: Option<Prefetch> = None,
    policy: Policy = Policy::default(),
    /// Instead of admin.live_rules.
    live_rules: Option<LiveRules> = None,
    /// Of the whole group.
    quota: Quota = Quota::default(),
    /// Of every user in it. local_size is a limit here; no memory is set aside.
    user_quota: Quota = Quota::default(),
    /// Different values for some users.
    user_quotas: BTreeMap<String, Quota> = Default::default(),
});

section!(Account {
    user: String = String::new(),
    user_file: Option<String> = None,
    password: String = String::new(),
    password_file: Option<String> = None,
});

section!(Monitor {
    /// An account that may look at the replication status. Needed for more than one server.
    user: Option<String> = None,
    /// Instead: a file with the name, read before each login.
    user_file: Option<String> = None,
    password: String = String::new(),
    password_file: Option<String> = None,
    interval: Ms = Ms(1_000),
    /// Find the other servers of the group.
    discover: bool = true,
    /// Different accounts for some servers, by address.
    servers: BTreeMap<String, Account> = Default::default(),
});

section!(Invalidation {
    /// Follow the binary log of the server, or the WAL of PostgreSQL, and stop using results whose tables have changed.
    enabled: bool = false,
    /// Instead of that: stop using results when a write to their tables passes through FunCache.
    writes: bool = false,
    /// An account that may read the log. Without: the one of the monitor.
    user: Option<String> = None,
    /// Instead: a file with the name, read before each login.
    user_file: Option<String> = None,
    password: String = String::new(),
    password_file: Option<String> = None,
    /// Results may be used until this age although the data has changed. Rules can say something else.
    min_ttl: Ms = Ms(0),
    /// Results are used up to this age while it is not known what changes.
    fallback_ttl: Ms = Ms(10_000),
    /// PostgreSQL: follow these databases. Empty: all that the account may connect to, the busiest first.
    databases: Vec<String> = vec![],
});

#[derive(Clone, Copy, Debug, Deserialize, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum NoReplica {
    Primary,
    Refuse,
}

/// Which SELECTs are mirrored.
#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum MirrorQueries {
    All,
    /// Those that run on the database, not those that the cache answers.
    Misses,
}
pub const MAX_MIRROR_PERCENT: u32 = 10_000;

section!(Mirror {
    /// Other servers that also get the SELECTs of clients. Empty: no mirroring.
    address: Addresses = Addresses::default(),
    user: String = String::new(),
    /// Instead: a file with the name, read before each login.
    user_file: Option<String> = None,
    password: String = String::new(),
    password_file: Option<String> = None,
    tls: BackendTls = BackendTls::Preferred,
    ca: Option<String> = None,
    queries: MirrorQueries = MirrorQueries::All,
    /// 0 = configured, but switched off at the start. More than 100: queries are sent several times.
    percent: u32 = 100,
    /// Also BEGIN and COMMIT, so that snapshots there last as long as those of clients.
    transactions: bool = true,
    /// To all the servers together. An open transaction has one for itself.
    connections: usize = 100,
    /// Queries that have waited longer for a connection are dropped.
    max_wait: Ms = Ms(1_000),
    /// For queries that wait or run. When it is used up, queries are dropped.
    max_memory: Size = Size(16 << 20),
    /// Longest run time.
    timeout: Ms = Ms(30_000),
});

section!(Reads {
    /// Sessions that connect here are placed on replicas.
    listen: Addresses = Addresses::default(),
    /// Replicas further behind get no sessions.
    max_lag: Ms = Ms(10_000),
    /// If there is no usable replica.
    fallback: NoReplica = NoReplica::Primary,
    /// Results read from replicas may be given to all sessions. Their age includes the lag.
    share_results: bool = true,
});

/// What a server group, or a user in it, may use. 0 = no limit.
#[derive(Clone, Debug, Default, PartialEq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct Quota {
    /// Group: a part of cache.local_size for it alone; without, the group shares the rest with others.
    /// User: a limit; no memory is set aside.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub local_size: Option<Size>,
    /// Limit in the shared cache.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub shared_size: Option<Size>,
    /// Over all proxies.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_connections: Option<usize>,
    /// Per second, over all proxies: what the cache does for this tenant. Queries wait when they are used up.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub request_units: Option<u64>,
    /// What is not used is saved, up to what is earned in this time. Default: 900.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub burst_seconds: Option<u64>,
    /// The most that can be used per second while there are savings. Default: 4 times request_units.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub burst_request_units: Option<u64>,
    /// Database: queries at the same time, over all proxies. The next ones wait.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub database_running: Option<u64>,
    /// Database: queries per second.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub database_queries: Option<u64>,
    /// Database: seconds of run time per second, so 0.5 = half a query at any time, on average.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub database_time: Option<f64>,
    /// The most per second while there are savings. Default: 4 times database_queries.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub burst_database_queries: Option<u64>,
    /// The same for database_time.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub burst_database_time: Option<f64>,
    /// Longest run time of one query. The server ends it: MySQL only SELECT, MariaDB every statement.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub database_timeout: Option<Ms>,
    /// How long a query waits for one of the database limits before it fails. Default: 10s. 0 = as long as it takes.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub database_wait: Option<Ms>,
    /// Do not enforce the database limits, only count what they would do.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub database_trial: Option<bool>,
    /// No logins.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub suspended: Option<bool>,
}
impl Quota {
    /// What `o` says, otherwise this.
    pub fn with(&self, o: &Quota) -> Quota {
        Quota {
            local_size: o.local_size.or(self.local_size),
            shared_size: o.shared_size.or(self.shared_size),
            max_connections: o.max_connections.or(self.max_connections),
            request_units: o.request_units.or(self.request_units),
            burst_seconds: o.burst_seconds.or(self.burst_seconds),
            burst_request_units: o.burst_request_units.or(self.burst_request_units),
            database_running: o.database_running.or(self.database_running),
            database_queries: o.database_queries.or(self.database_queries),
            database_time: o.database_time.or(self.database_time),
            burst_database_queries: o.burst_database_queries.or(self.burst_database_queries),
            burst_database_time: o.burst_database_time.or(self.burst_database_time),
            database_timeout: o.database_timeout.or(self.database_timeout),
            database_wait: o.database_wait.or(self.database_wait),
            database_trial: o.database_trial.or(self.database_trial),
            suspended: o.suspended.or(self.suspended),
        }
    }
    /// Without the limits that are 0.
    pub fn effective(mut self) -> Quota {
        self.local_size = self.local_size.filter(|s| s.0 > 0);
        self.shared_size = self.shared_size.filter(|s| s.0 > 0);
        self.max_connections = self.max_connections.filter(|n| *n > 0);
        self.request_units = self.request_units.filter(|n| *n > 0);
        self.burst_seconds = self.burst_seconds.filter(|n| *n > 0);
        self.burst_request_units = self.burst_request_units.filter(|n| *n > 0);
        // database_wait = 0 has a meaning: no end.
        self.database_running = self.database_running.filter(|n| *n > 0);
        self.database_queries = self.database_queries.filter(|n| *n > 0);
        self.database_time = self.database_time.filter(|n| *n > 0.0);
        self.burst_database_queries = self.burst_database_queries.filter(|n| *n > 0);
        self.burst_database_time = self.burst_database_time.filter(|n| *n > 0.0);
        self.database_timeout = self.database_timeout.filter(|n| n.0 > 0);
        self
    }
    pub fn check(&self) -> Result<()> {
        ensure!(self.burst_seconds.is_none_or(|n| n <= 30 * 86_400), "burst_seconds: at most 30 days");
        let all = [self.request_units, self.burst_request_units];
        ensure!(all.iter().flatten().all(|n| *n <= 1_000_000_000), "request_units: at most 1000000000 per second");
        let all = [self.database_queries, self.burst_database_queries, self.database_running];
        ensure!(
            all.iter().flatten().all(|n| *n <= 1_000_000_000),
            "database_queries, database_running: at most 1000000000"
        );
        let all = [self.database_time, self.burst_database_time];
        ensure!(
            all.iter().flatten().all(|n| (0.0..=100_000.0).contains(n)),
            "database_time: from 0 to 100000 seconds per second"
        );
        let all = [self.database_timeout, self.database_wait];
        ensure!(
            all.iter().flatten().all(|n| n.0 <= 30 * 86_400_000),
            "database_timeout, database_wait: at most 30 days"
        );
        Ok(())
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

#[derive(Clone, Copy, Debug, Deserialize, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum Compress {
    Off,
    /// When memory is short, and not what is used often.
    Auto,
    Always,
}
#[derive(Clone, Copy, Debug, Deserialize, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum PackMethod {
    Lz4,
    Zstd,
}

section!(Memory {
    limit: Option<Limit> = None,
});
section!(Cache {
    local_size: Size = Size(256 << 20),
    /// Larger results are passed through and never cached.
    max_result: Size = Size(4 << 20),
    /// Keep results compressed in memory.
    compress: Compress = Compress::Off,
    /// `lz4` is faster, `zstd` saves more.
    compress_method: PackMethod = PackMethod::Lz4,
    /// For zstd.
    compress_level: i32 = 1,
    /// Only results of at least this size, and only if this part of it is saved.
    compress_min_size: Size = Size(1 << 10),
    compress_min_saving: f64 = 0.1,
    /// `auto`: from this part of `local_size`, or of the limit of a group or user.
    compress_when_full: f64 = 0.9,
    /// `auto`: results that are used more often, per second, are not compressed.
    compress_max_hits: f64 = 10.0,
    /// If the results of a query do not get smaller, try one of so many again.
    compress_retry: u32 = 50,
    /// How long a client waits for an identical query of another client before it runs its own.
    coalesce_timeout: Ms = Ms(60_000),
    /// Also keep results with warnings, if these only depend on the data and the query.
    with_warnings: bool = true,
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
    /// At most this many at once. How many really run follows the speed of the database.
    concurrency: usize = 32,
    /// Fewer at once when queries take this much longer than usual.
    max_slowdown: f64 = 2.0,
    /// Fewer at once when queries take longer the more of them run: 0 = no influence, 1 = twice as many take twice as long.
    max_saturation: f64 = 0.5,
    /// An idle client connection may be borrowed for queries that took up to this long.
    borrow_max: Ms = Ms(250),
    /// Optional account used to run refreshes on dedicated connections.
    user: Option<String> = None,
    /// Instead: a file with the name, read before each login.
    user_file: Option<String> = None,
    password: Option<String> = None,
    password_file: Option<String> = None,
});

section!(Pool { enabled: bool = false, max_idle: usize = 100, idle_timeout: Ms = Ms(60_000) });

#[derive(Clone, Copy, Debug, Deserialize, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum Share {
    /// Where it saves time, by what was measured.
    Auto,
    Always,
}

section!(Fdb {
    /// Set to enable FoundationDB for shared state (rules, flushes, statistics).
    cluster_file: Option<String> = None,
    /// Use a copy of the cluster file in this directory, for a file that must not or cannot be written to.
    state_dir: Option<String> = None,
    prefix: String = "funcache".into(),
    /// How often the proxies tell each other how many connections and running queries their users have.
    exchange_interval: Ms = Ms(2_500),
    /// Give up after this long.
    timeout: Ms = Ms(500),
});

section!(Shared {
    /// Results with a shorter TTL stay local.
    min_ttl: Ms = Ms(1_000),
    /// Which queries use the shared cache.
    share: Share = Share::Auto,
    /// auto: the time saved, on average over all lookups, must be this many times the time of a lookup.
    share_gain: f64 = 2.0,
    /// auto: share one in this many results of the other queries, to see how often they would be found. 0 = none.
    share_sample: u64 = 64,
    /// auto: assume that at least this part of the results is found. Keeps very slow queries shared.
    share_min_found: f64 = 0.01,
    /// A cache node that says nothing for this long is taken for lost: another one takes its place, or the server.
    timeout: Ms = Ms(200),
});

section!(Node {
    /// Set to keep results of all proxies here: address and port for the proxies.
    listen: Option<String> = None,
    /// How the proxies reach it, if not at that address.
    address: Option<String> = None,
    /// Which part of the results it has depends on this name, `address` by default. Set it if the address changes.
    name: Option<String> = None,
    /// Memory for results.
    size: Size = Size(1 << 30),
    /// When it is stopped, it hands its results over to the other nodes, for at most this long.
    leave_time: Ms = Ms(10_000),
    /// After the start, /readyz waits until the other nodes have handed over what belongs here, for at most this long.
    ready_wait: Ms = Ms(60_000),
});

section!(Policy {
    /// Without FoundationDB: where rules are kept. With it: imported once, when no rules exist yet.
    file: Option<String> = None,
});

// For a port that speaks HTTP. Without a certificate it has no TLS.
section!(HttpTls {
    cert: Option<String> = None,
    key: Option<String> = None,
});

section!(Admin {
    listen: String = "127.0.0.1:3380".into(),
    token: Option<String> = None,
    /// Instead: a file with a valid token in each line, read before each use.
    token_file: Option<String> = None,
    /// Allows looking, but no changes.
    read_token: Option<String> = None,
    read_token_file: Option<String> = None,
    tls: HttpTls = HttpTls::default(),
    mcp: Mcp = Mcp::Full,
    live_rules: LiveRules = LiveRules::Allow,
});

/// What AI assistants can do at /mcp.
#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Mcp {
    Full,
    Read,
    Off,
}

section!(Health {
    /// Set to answer /livez and /readyz there, for everybody.
    listen: Option<String> = None,
    /// Also /metrics, which has names of users and texts of queries.
    metrics: bool = false,
    /// Also for the checks.
    tls: HttpTls = HttpTls::default(),
});

section!(Shutdown {
    /// After the signal to stop, go on as before for this long, while load balancers learn of it.
    delay: Ms = Ms(0),
    /// Then let sessions finish what they do, for at most this long. 0 = cut them.
    drain: Ms = Ms(0),
});

section!(Stats {
    /// Measure response times.
    timing: bool = true,
    /// Follow one statement in this many to find out which queries are worth caching, and with which TTL. 0 = off.
    sample: u64 = 8,
    /// Keep the numbers of the last 24 hours in memory, for `funcache report --since`.
    history: bool = true,
    /// Show this many query patterns one by one in /metrics.
    metrics_queries: usize = 100,
    /// And this many users.
    metrics_users: usize = 20,
    /// These are the ones with the most load lately: what is older than this counts half, twice as old a quarter.
    metrics_recent: Ms = Ms(600_000),
});

/// A mistake in the configuration, and the server group that it is in, if it is in one.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct Wrong {
    pub server_group: Option<String>,
    pub message: String,
}
impl Wrong {
    pub fn of(group: &str, e: impl std::fmt::Display) -> Self {
        Wrong { server_group: Some(group.into()), message: format!("group {group}: {e:#}") }
    }
}
/// All that were found: those that are in no group first.
#[derive(Debug)]
pub struct Invalid(pub Vec<Wrong>);
impl std::error::Error for Invalid {}
impl std::fmt::Display for Invalid {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.write_str(&self.0.iter().map(|w| w.message.trim_end()).collect::<Vec<_>>().join("\n"))
    }
}
impl Invalid {
    /// What an error says about groups.
    pub fn list(e: &anyhow::Error) -> Vec<Wrong> {
        match e.downcast_ref::<Invalid>() {
            Some(i) => i.0.clone(),
            None => vec![Wrong { server_group: None, message: format!("{e:#}") }],
        }
    }
}

/// What to know for reading a file while there may be groups at work already.
#[derive(Default)]
pub struct Situation<'a> {
    /// What is in use. Its groups go on as they are if their new settings are wrong.
    pub now: Option<&'a Config>,
    /// Groups that turned out not to work.
    pub refused: &'a [Wrong],
    /// Only a cache node: it does not use the files of the groups.
    pub node: bool,
}

thread_local!(
    /// For `Picked`: which one to look at, and how many there were.
    static PICK: std::cell::Cell<(usize, usize)> = const { std::cell::Cell::new((0, 0)) };
    /// Is this only about what is outside of groups?
    static NO_GROUPS: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
);
fn groups<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Vec<Group>, D::Error> {
    if NO_GROUPS.get() {
        return serde::de::IgnoredAny::deserialize(d).map(|_| vec![]);
    }
    Vec::deserialize(d)
}
/// Looks at only one group in a file, to find out the line with its mistake.
struct Picked;
impl<'de> Deserialize<'de> for Picked {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let (wanted, at) = PICK.get();
        PICK.set((wanted, at + 1));
        if wanted == at {
            Group::deserialize(d)?;
        } else {
            serde::de::IgnoredAny::deserialize(d)?;
        }
        Ok(Picked)
    }
}
fn mistake(t: &str, group: usize) -> Option<String> {
    #[derive(Deserialize)]
    struct Groups {
        #[allow(dead_code)]
        group: Vec<Picked>,
    }
    PICK.set((group, 0));
    toml::from_str::<Groups>(t).err().map(|e| e.to_string())
}

/// The file, with each group by itself, so that a mistake in one does not hide the others.
fn read(path: &str, t: &str) -> Result<(Config, Vec<Result<Group, Wrong>>)> {
    let whole = match toml::from_str::<Config>(t) {
        Ok(mut c) => {
            let groups = std::mem::take(&mut c.group).into_iter().map(Ok).collect();
            return Ok((c, groups));
        }
        Err(e) => anyhow!("{path}: {e}"),
    };
    let Ok(mut table) = toml::from_str::<toml::Table>(t) else { return Err(whole) };
    let mut groups = vec![];
    if let Some(toml::Value::Array(all)) = table.get("group").cloned() {
        table.remove("group");
        for (i, g) in all.into_iter().enumerate() {
            let name = g.get("name").and_then(|n| n.as_str()).filter(|n| !n.is_empty()).map(String::from);
            groups.push(Group::deserialize(g).map_err(|e| {
                let e = mistake(t, i).unwrap_or_else(|| e.to_string());
                match name {
                    Some(n) => Wrong::of(&n, e),
                    None => {
                        Wrong { server_group: None, message: format!("group number {}, without a name: {e}", i + 1) }
                    }
                }
            }));
        }
    }
    let bad: Vec<_> = groups.iter().filter_map(|g| g.as_ref().err().cloned()).collect();
    let old = renamed(&mut table);
    match Config::deserialize(table) {
        Ok(c) if old || !bad.is_empty() => Ok((c, groups)),
        // The first error says better where it is.
        _ if bad.is_empty() => Err(whole),
        Ok(_) => Err(whole),
        Err(e) => {
            // With the line, unless the first mistake in the text is only a setting that has another place now.
            NO_GROUPS.set(true);
            let first = toml::from_str::<Config>(t).err().filter(|_| !old);
            NO_GROUPS.set(false);
            let common = Wrong { server_group: None, message: format!("{path}: {}", first.unwrap_or(e)) };
            Err(Invalid([common].into_iter().chain(bad).collect()).into())
        }
    }
}

/// Settings that older versions had in another place, or for results in FoundationDB.
/// Were there any?
/// `"60%"` in `cache.local_size` and `node.size` is a part of `memory.limit`, or of what there is. None = no such thing.
fn parts(t: &str, whole: impl Fn() -> Option<u64>) -> Result<Option<String>> {
    type At = toml::Spanned<toml::Value>;
    #[derive(Default, Deserialize)]
    #[serde(default)]
    struct Sizes {
        cache: BTreeMap<String, At>,
        node: BTreeMap<String, At>,
    }
    let Some(all) = t.contains('%').then(|| toml::from_str::<toml::Table>(t).ok()).flatten() else {
        return Ok(None);
    };
    let Ok(sizes) = toml::from_str::<Sizes>(t) else { return Ok(None) };
    let limit = all.get("memory").and_then(|m| m.get("limit")).cloned();
    let limit = match limit.and_then(|l| Limit::deserialize(l).ok()) {
        Some(Limit::Size(s)) => Some(s.0),
        _ => whole(),
    };
    // Only these places in the text change, so that errors have the right line.
    let mut places = vec![];
    for (section, of, name) in [("cache", &sizes.cache, "local_size"), ("node", &sizes.node, "size")] {
        let Some(v) = of.get(name) else { continue };
        let Some(p) = v.get_ref().as_str().and_then(|v| v.strip_suffix('%')) else { continue };
        let p = p.parse::<u64>().ok().filter(|p| (1..=100).contains(p));
        let p = p.with_context(|| format!("{section}.{name}: from 1% to 100%, or a size"))?;
        let limit = limit.with_context(|| format!("{section}.{name}: unknown memory; give memory.limit, or a size"))?;
        places.push((v.span(), format!("\"{}K\"", (limit / 100 * p) >> 10)));
    }
    places.sort_by_key(|p| std::cmp::Reverse(p.0.start));
    let mut text = t.to_string();
    for (at, size) in &places {
        text.replace_range(at.clone(), size);
    }
    Ok((!places.is_empty()).then_some(text))
}

fn renamed(t: &mut toml::Table) -> bool {
    let Some(fdb) = t.get_mut("fdb").and_then(|f| f.as_table_mut()) else { return false };
    let before = fdb.len();
    let mut moved = toml::Table::new();
    for k in ["min_ttl", "share", "share_gain", "share_sample", "share_min_found"] {
        if let Some(v) = fdb.remove(k) {
            tracing::warn!("the setting fdb.{k} is now shared.{k}");
            moved.insert(k.into(), v);
        }
    }
    for k in ["cache", "cache_cluster_file", "max_size", "lock_first", "store_uses", "read_age"] {
        if fdb.remove(k).is_some() {
            tracing::warn!("fdb.{k} is not used any more: results are shared by cache nodes, see docs/shared-cache.md");
        }
    }
    let any = fdb.len() < before;
    let shared = t.entry("shared").or_insert_with(|| toml::Table::new().into());
    if let Some(s) = shared.as_table_mut() {
        for (k, v) in moved {
            s.entry(k).or_insert(v);
        }
    }
    any
}

impl Monitor {
    pub fn on(&self) -> bool {
        self.user.is_some() || self.user_file.is_some()
    }
    pub fn login(&self, address: &str) -> Login {
        let all = || Login::of(&self.user, &self.user_file, &self.password, &self.password_file);
        let own = |a: &Account| Login::of(&Some(a.user.clone()), &a.user_file, &a.password, &a.password_file);
        self.servers.get(address).and_then(own).or_else(all).unwrap_or_else(|| Login::text("", ""))
    }
}
impl Invalidation {
    pub fn has_user(&self) -> bool {
        self.user.is_some() || self.user_file.is_some()
    }
}
impl Prefetch {
    pub fn login(&self) -> Option<Login> {
        Login::of(&self.user, &self.user_file, self.password.as_deref().unwrap_or(""), &self.password_file)
    }
}
impl Mirror {
    pub fn login(&self) -> Login {
        let u = Some(self.user.clone());
        Login::of(&u, &self.user_file, &self.password, &self.password_file).unwrap_or_else(|| Login::text("", ""))
    }
}
impl Admin {
    pub fn token(&self) -> Option<Source> {
        Source::of(&self.token, &self.token_file)
    }
    pub fn read_token(&self) -> Option<Source> {
        Source::of(&self.read_token, &self.read_token_file)
    }
}

impl Config {
    /// `change`: what the command line says instead. With `skip_invalid_groups` also what is wrong with the groups
    /// that are not in it, or that are there as they were before.
    pub fn parse(path: &str, t: &str, change: impl FnOnce(&mut Config), s: &Situation) -> Result<(Self, Vec<Wrong>)> {
        let other = parts(t, crate::limit::machine).map_err(|e| anyhow!("{path}: {e}"))?;
        let (mut c, groups) = read(path, other.as_deref().unwrap_or(t))?;
        change(&mut c);
        if groups.is_empty() {
            c.check()?;
            crate::secrets::check(&c)?;
            crate::secrets::check_group(&c).with_context(|| format!("group {}", c.cluster))?;
            return Ok((c, vec![]));
        }
        let wrong = c.choose(groups, s)?;
        // Without any group, it would be about a database that nobody has asked for.
        let common = match c.group.is_empty() {
            true => None,
            false => c.check().and_then(|()| crate::secrets::check(&c)).err(),
        };
        let skip = c.skip_invalid_groups && !c.group.is_empty() && wrong.iter().all(|w| w.server_group.is_some());
        if common.is_none() && (skip || wrong.is_empty()) {
            return Ok((c, wrong));
        }
        Err(Invalid(common.iter().flat_map(Invalid::list).chain(wrong).collect()).into())
    }

    /// Take the groups that can be used, also together. If two do not fit together, the one is wrong that is new or has
    /// changed; and a group that works already never ends because of a mistake.
    fn choose(&mut self, groups: Vec<Result<Group, Wrong>>, s: &Situation) -> Result<Vec<Wrong>> {
        let before = |name: &str| s.now?.group.iter().find(|g| g.name == name);
        let works = |c: &Config| {
            c.check_alone()?;
            crate::secrets::check_group(c)?;
            if !s.node {
                crate::mysql::backend::Backend::check(&c.backend)?;
                crate::mirror::Mirror::check(&c.mirror)?;
            }
            anyhow::Ok(())
        };
        let alone = |g: &Group| {
            if let Some(w) = s.refused.iter().find(|w| w.server_group.as_deref() == Some(&g.name)) {
                return Some(w.clone());
            }
            works(&self.with(g)).err().map(|e| match g.name.is_empty() {
                true => Wrong { server_group: None, message: format!("a group without a name: {e:#}") },
                false => Wrong::of(&g.name, format!("{e:#}")),
            })
        };
        let mut wrong: BTreeMap<usize, Wrong> = Default::default();
        for (i, g) in groups.iter().enumerate() {
            let w = match g {
                Ok(g) => alone(g),
                Err(w) => Some(w.clone()),
            };
            wrong.extend(w.map(|w| (i, w)));
        }
        let all = loop {
            // First those that stay as they are, then the changed ones, then the new ones.
            let mut order: Vec<(u8, usize, &Group)> = vec![];
            for (i, g) in groups.iter().enumerate() {
                match (wrong.get(&i), g) {
                    (Some(w), _) => order.extend(w.server_group.as_deref().and_then(before).map(|g| (0, i, g))),
                    (None, Ok(g)) => match before(&g.name) {
                        Some(b) => order.push(((format!("{b:?}") != format!("{g:?}")) as u8, i, g)),
                        None => order.push((2, i, g)),
                    },
                    _ => {}
                }
            }
            order.sort_by_key(|x| (x.0, x.1));
            // A name that is there twice.
            let mut names = std::collections::HashSet::new();
            order.retain(|x| x.0 > 0 || names.insert(&x.2.name));
            let stay = order.iter().filter(|x| x.0 == 0).count();
            let flat: Vec<_> = order.iter().map(|x| self.with(x.2)).collect();
            self.check_together(&flat[..stay])?;
            let bad = (stay + 1..=flat.len()).find_map(|n| Some((n - 1, self.check_together(&flat[..n]).err()?)));
            match bad {
                Some((n, e)) => wrong.insert(order[n].1, Wrong::of(&order[n].2.name, format!("{e:#}"))),
                None => break order,
            };
        };
        // Those that stay must also work with what has changed for all groups.
        for (_, _, g) in all.iter().filter(|x| wrong.contains_key(&x.1)) {
            let c = self.with(g);
            if s.now.is_some_and(|now| format!("{:?}", now.with(g)) != format!("{c:?}"))
                && let Err(e) = works(&c)
            {
                let message = format!("group {} does not work with what has changed for all groups: {e:#}", g.name);
                let common = Wrong { server_group: None, message };
                return Err(Invalid([common].into_iter().chain(wrong.into_values()).collect()).into());
            }
        }
        let mut all: Vec<_> = all.into_iter().map(|(_, i, g)| (i, g.clone())).collect();
        all.sort_by_key(|x| x.0);
        self.group = all.into_iter().map(|x| x.1).collect();
        Ok(wrong.into_values().collect())
    }
    /// Settings that only count at the start: take them from `now`, the configuration in use. Returns the names of those
    /// that would be different.
    pub fn keep(&mut self, now: &Config) -> Vec<String> {
        let mut differ = vec![];
        macro_rules! keep {
            ($($($f:ident).+),* $(,)?) => {$(
                if format!("{:?}", self.$($f).+) != format!("{:?}", now.$($f).+) {
                    differ.push([$(stringify!($f)),+].join("."));
                    self.$($f).+ = now.$($f).+.clone();
                }
            )*};
        }
        keep!(
            name,
            threads,
            socket_mode,
            cache.max_result,
            fdb.cluster_file,
            fdb.state_dir,
            fdb.prefix,
            fdb.timeout,
            node.listen,
            node.address,
            node.name,
            node.size,
            node.leave_time,
            node.ready_wait,
            admin.listen,
            health.listen,
            health.metrics,
            health.tls,
        );
        differ
    }
    /// For reading the log of a server.
    pub fn invalidation_account(&self, address: &str) -> Login {
        let i = &self.invalidation;
        Login::of(&i.user, &i.user_file, &i.password, &i.password_file).unwrap_or_else(|| self.monitor.login(address))
    }
    /// The settings of each server group.
    pub fn groups(&self) -> Vec<Config> {
        if self.group.is_empty() {
            return vec![Config { quota: self.quota.clone().effective(), ..self.clone() }];
        }
        self.group.iter().map(|g| self.with(g)).collect()
    }
    /// The settings of one of them.
    fn with(&self, g: &Group) -> Config {
        let pg = |g: &Group| g.protocol == Protocol::Postgresql;
        Config {
            cluster: g.name.clone(),
            listen: g.listen.clone(),
            backend: g.backend.clone(),
            protocol: g.protocol,
            // What is common is for MySQL.
            monitor: g.monitor.clone().unwrap_or_else(|| if pg(g) { Default::default() } else { self.monitor.clone() }),
            invalidation: g
                .invalidation
                .clone()
                .unwrap_or_else(|| if pg(g) { Default::default() } else { self.invalidation.clone() }),
            reads: g.reads.clone(),
            mirror: g.mirror.clone(),
            prefetch: g
                .prefetch
                .clone()
                .unwrap_or_else(|| if pg(g) { Default::default() } else { self.prefetch.clone() }),
            policy: g.policy.clone(),
            live_rules: g.live_rules,
            quota: g.quota.clone().effective(),
            users: g.users.clone(),
            user_quota: g.user_quota.clone(),
            user_quotas: g.user_quotas.clone(),
            group: vec![],
            ..self.clone()
        }
    }

    pub fn check(&self) -> Result<()> {
        let groups = self.groups();
        for g in &groups {
            g.check_alone().with_context(|| format!("group {}", g.cluster))?;
        }
        self.check_together(&groups)?;
        self.socket_mode()?;
        ensure!((1..=9).contains(&self.compression_level), "compression_level: 1 to 9");
        ensure!(self.users.is_empty(), "users: only in a group");
        if !self.group.is_empty() {
            let d = Config::default();
            ensure!(
                self.listen == d.listen
                    && self.cluster == d.cluster
                    && self.backend.address == d.backend.address
                    && self.reads.listen.0.is_empty()
                    && self.mirror.address.0.is_empty()
                    && self.quota == d.quota
                    && self.user_quota == d.user_quota
                    && self.user_quotas.is_empty(),
                "with groups, set listen, name, backend, reads, mirror and quotas in each group"
            );
        }
        ensure!(self.cache.local_size.0 >= 1 << 20, "cache.local_size: at least 1MB");
        let part = |x: f64| (0.0..=1.0).contains(&x);
        ensure!(part(self.cache.compress_min_saving), "cache.compress_min_saving: between 0 and 1");
        ensure!((1..=19).contains(&self.cache.compress_level), "cache.compress_level: from 1 to 19");
        ensure!(part(self.cache.compress_when_full), "cache.compress_when_full: between 0 and 1");
        ensure!(self.stats.sample < 1 << 32, "stats.sample is too large");
        ensure!(self.tls.cert.is_some() == self.tls.key.is_some(), "tls: set both cert and key");
        for (name, t) in [("admin.tls", &self.admin.tls), ("health.tls", &self.health.tls)] {
            ensure!(t.cert.is_some() == t.key.is_some(), "{name}: set both cert and key");
        }
        ensure!(self.connection_max_age.0 == 0 || self.connection_max_age.0 >= 1000, "connection_max_age: at least 1s");
        ensure!(self.cache.max_result.0 <= 8 << 20, "cache.max_result: at most 8MB (largest message to a cache node)");
        ensure!(!self.fdb.prefix.is_empty() && !self.fdb.prefix.contains('/'), "fdb.prefix: not empty, no '/'");
        let n = &self.node;
        ensure!(
            n.listen.is_none() || self.fdb.cluster_file.is_some(),
            "node.listen needs fdb.cluster_file: the proxies find the node there"
        );
        let anywhere = |l: &String| l.starts_with("0.0.0.0:") || l.starts_with("[::]:") || l.starts_with(':');
        ensure!(
            !n.listen.as_ref().is_some_and(anywhere) || n.address.is_some(),
            "node.address: under which address do the proxies reach this node?"
        );
        ensure!(
            n.name.as_ref().is_none_or(|n| !n.is_empty() && n.len() <= 255 && !n.contains(char::is_control)),
            "node.name: 1 to 255 characters"
        );
        ensure!(n.size.0 >= 4 * self.cache.max_result.0, "node.size: at least 4 times cache.max_result");
        let d = self.shutdown.delay.0.max(self.shutdown.drain.0);
        ensure!(d <= 86_400_000, "shutdown.delay and shutdown.drain: at most 24h");
        ensure!(!self.health.metrics || self.health.listen.is_some(), "health.metrics needs health.listen");
        ensure!(self.shared.timeout.0 >= 10, "shared.timeout: at least 10ms");
        let local = self.admin.listen.starts_with("127.")
            || self.admin.listen.starts_with("[::1]")
            || self.admin.listen.starts_with("localhost");
        ensure!(
            local || self.admin.token().is_some(),
            "admin.token is required when admin.listen is not a local address"
        );
        ensure!(
            self.admin.read_token().is_none() || self.admin.token().is_some(),
            "admin.read_token needs admin.token: without one, everybody may change everything"
        );
        Ok(())
    }

    pub fn socket_mode(&self) -> Result<u32> {
        let m = u32::from_str_radix(&self.socket_mode, 8).ok().filter(|m| *m <= 0o777);
        m.with_context(|| format!("socket_mode: like \"0777\", not {:?}", self.socket_mode))
    }

    /// A group by itself.
    fn check_alone(&self) -> Result<()> {
        let ok =
            !self.cluster.is_empty() && self.cluster.chars().all(|c| c.is_ascii_alphanumeric() || "-_.".contains(c));
        ensure!(ok, "name of a cluster or group: letters, digits, '-', '_' and '.', not {:?}", self.cluster);
        ensure!(!self.listen.0.is_empty(), "set listen");
        let b = &self.backend;
        let max = if b.compression.contains(&Compression::Zlib) { 9 } else { 22 };
        ensure!(
            b.compression.is_empty() || (1..=max).contains(&b.compression_level),
            "backend.compression_level: 1 to 9 for zlib, 1 to 22 for zstd"
        );
        self.check_group()
    }
    /// Groups beside each other.
    fn check_together(&self, groups: &[Config]) -> Result<()> {
        let mut names = std::collections::HashSet::new();
        let twice = groups.iter().find(|g| !names.insert(&g.cluster));
        ensure!(twice.is_none(), "two groups are called {}", twice.unwrap().cluster);
        self.check_ports(groups)?;
        let reserved: u64 = groups.iter().filter_map(|g| g.quota.local_size).map(|s| s.0).sum();
        let common = groups.iter().any(|g| g.quota.local_size.is_none());
        ensure!(
            reserved + if common { 1 << 20 } else { 0 } <= self.cache.local_size.0.max(1 << 20) || reserved == 0,
            "the groups' quota.local_size together must fit into cache.local_size, and leave something for groups without"
        );
        Ok(())
    }

    /// Groups on one port are told apart by the user.
    fn check_ports(&self, groups: &[Config]) -> Result<()> {
        let mut ports: std::collections::HashMap<&str, (bool, Vec<&Config>)> = Default::default();
        for g in groups {
            for (addr, reads) in g.ports() {
                let p = ports.entry(addr).or_insert((reads, vec![]));
                ensure!(
                    p.1.iter().all(|o| o.protocol == g.protocol),
                    "{addr}: MySQL and PostgreSQL need different ports"
                );
                ensure!(p.0 == reads, "{addr}: use different ports for listen and reads.listen");
                p.1.push(g);
            }
        }
        for (addr, (_, v)) in ports {
            let open: Vec<_> = v.iter().filter(|g| g.users.is_empty()).map(|g| g.cluster.as_str()).collect();
            ensure!(
                open.len() < 2,
                "groups {} have the same port {addr}: set users in all but one",
                open.join(" and ")
            );
            let mut seen = std::collections::HashSet::new();
            let twice = v.iter().flat_map(|g| &g.users).find(|u| !seen.insert(*u));
            ensure!(twice.is_none(), "user {} is in two groups with the port {addr}", twice.unwrap());
        }
        Ok(())
    }
    /// Addresses, and whether they are for reading from replicas.
    pub fn ports(&self) -> impl Iterator<Item = (&str, bool)> {
        let reads = self.reads.listen.0.iter().map(|a| (a.as_str(), true));
        self.listen.0.iter().map(|a| (a.as_str(), false)).chain(reads)
    }

    /// What does not work yet must not look as if it did.
    fn check_postgresql(&self) -> Result<()> {
        let b = &self.backend;
        for (set, what) in [
            (b.proxy_protocol, "backend.proxy_protocol: PostgreSQL does not understand it"),
            (!b.compression.is_empty(), "backend.compression"),
        ] {
            ensure!(!set, "not possible with protocol = \"postgresql\" so far: {what}");
        }
        Ok(())
    }

    fn check_mongodb(&self) -> Result<()> {
        let b = &self.backend;
        for (set, what) in [
            (b.proxy_protocol, "backend.proxy_protocol"),
            (!b.compression.is_empty(), "backend.compression"),
            (!self.users.is_empty(), "users: each server group needs its own address"),
            (self.monitor.on(), "monitor.user, which is not needed: servers tell their role without a login"),
        ] {
            ensure!(!set, "not possible with protocol = \"mongodb\" so far: {what}");
        }
        Ok(())
    }

    fn check_group(&self) -> Result<()> {
        [&self.quota, &self.user_quota].into_iter().chain(self.user_quotas.values()).try_for_each(Quota::check)?;
        ensure!(
            (self.prefetch.user.is_some() || self.prefetch.user_file.is_some())
                == (self.prefetch.password.is_some() || self.prefetch.password_file.is_some()),
            "prefetch: set both user and password"
        );
        if self.protocol == Protocol::Postgresql {
            self.check_postgresql()?;
        }
        if self.protocol == Protocol::Mongodb {
            self.check_mongodb()?;
        }
        let n = self.backend.address.0.len();
        ensure!(n > 0, "backend.address: no server");
        let b = &self.backend;
        ensure!(
            matches!(b.tls, BackendTls::Disabled | BackendTls::Preferred) || !b.address.0.iter().any(|a| is_path(a)),
            "backend.tls: a Unix socket in backend.address needs no TLS"
        );
        ensure!(self.monitor.interval.0 >= 100, "monitor.interval: at least 100ms");
        let finds = self.monitor.on() || self.protocol == Protocol::Mongodb;
        ensure!(finds || n == 1, "several servers need monitor.user, to find out which one is the primary");
        ensure!(
            finds || self.reads.listen.0.is_empty(),
            "reads.listen needs monitor.user, to find the replicas and how far they are behind"
        );
        let i = &self.invalidation;
        ensure!(
            !(i.enabled && i.writes),
            "invalidation: either enabled, which knows all changes, or writes, which knows those made through FunCache"
        );
        ensure!(
            !i.enabled || i.has_user() || self.monitor.on(),
            "invalidation needs an account that may read the binary log: set invalidation.user or monitor.user"
        );
        ensure!(
            i.databases.is_empty() || self.protocol == Protocol::Postgresql,
            "invalidation.databases is for protocol = \"postgresql\": the binary log has all databases"
        );
        let m = &self.mirror;
        if !m.address.0.is_empty() {
            ensure!(!m.user.is_empty() || m.user_file.is_some(), "mirror.user: an account that may read there");
            let twice = m.address.0.iter().find(|a| self.backend.address.0.contains(a));
            ensure!(twice.is_none(), "mirror.address: {} is the database itself", twice.unwrap());
            ensure!(m.percent <= MAX_MIRROR_PERCENT, "mirror.percent: at most {MAX_MIRROR_PERCENT}");
            ensure!(m.connections > 0, "mirror.connections: at least 1");
            ensure!(m.max_wait.0 > 0 && m.timeout.0 > 0, "mirror.max_wait and mirror.timeout: more than 0");
            ensure!(m.max_memory.0 >= 64 << 10, "mirror.max_memory: at least 64KB");
        }
        ensure!(self.fdb.exchange_interval.0 >= 100, "fdb.exchange_interval: at least 100ms");
        let f = &self.shared;
        ensure!(f.share_gain.is_finite() && f.share_gain >= 0.0, "shared.share_gain: a number, not negative");
        ensure!(self.stats.metrics_recent.0 >= 1_000, "stats.metrics_recent: at least 1s");
        ensure!((0.0..=1.0).contains(&f.share_min_found), "shared.share_min_found: from 0 to 1");
        ensure!(i.min_ttl.0 <= crate::policy::MAX_TTL_MS, "invalidation.min_ttl: at most 24h");
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn parts_of_memory() {
        let of = |t: &str| parts(t, || Some(1 << 30));
        let get = |t: &str| -> Config { toml::from_str(&of(t).unwrap().unwrap()).unwrap() };
        let c = get("listen = \":1\"\n[cache]\nlocal_size = \"50%\"\n[node]\nsize = '25%'");
        let near = |a: u64, mb: u64| a.abs_diff(mb << 20) < 1 << 20;
        assert!(near(c.cache.local_size.0, 512) && near(c.node.size.0, 256) && c.listen.0 == [":1"]);
        let c = get("[memory]\nlimit = \"100MB\"\n[cache]\nlocal_size = \"60%\"");
        assert!(near(c.cache.local_size.0, 60) && c.memory.limit == Some(Limit::Size(Size(100 << 20))));
        assert!(near(get("memory.limit = \"auto\"\ncache.local_size = \"10%\"").cache.local_size.0, 102));
        assert!(of("# 50%\ncache.local_size = \"1MB\"").unwrap().is_none());
        for bad in ["0%", "101%", "x%"] {
            assert!(of(&format!("cache.local_size = \"{bad}\"")).is_err(), "{bad}");
        }
        assert!(parts("node.size = \"5%\"", || None).is_err());
        assert!(toml::from_str::<Config>("memory.limit = \"much\"").is_err());
    }

    /// With these groups in use: the names and ports of those that would be, and what is wrong.
    fn read_with(t: &str, now: Option<&Config>) -> Result<(Config, Vec<Wrong>)> {
        Config::parse("x.toml", t, |_| {}, &Situation { now, ..Default::default() })
    }
    fn group(name: &str, port: u16, more: &str) -> String {
        format!("[[group]]\nname = \"{name}\"\nlisten = \":{port}\"\n{more}\n")
    }
    const SKIP: &str = "skip_invalid_groups = true\n";
    fn used(r: &(Config, Vec<Wrong>)) -> String {
        let g = r.0.group.iter().map(|g| format!("{}{}", g.name, g.listen.0[0]));
        let w = r.1.iter().map(|w| format!("!{}", w.server_group.as_deref().unwrap_or("?")));
        g.chain(w).collect::<Vec<_>>().join(" ")
    }

    #[test]
    fn mistakes_have_their_group() {
        let good = group("a", 1, "");
        let all = |t: &str| {
            let e = read_with(t, None).unwrap_err();
            Invalid::list(&e).into_iter().map(|w| (w.server_group.unwrap_or_default(), w.message)).collect::<Vec<_>>()
        };
        // Not only the first, with the line of each.
        let two = format!(
            "{good}{}{}{}",
            group("b", 2, "colour = 1"),
            group("c", 3, "[group.backend]\ntls = \"x\""),
            group("d", 4, "")
        );
        let e = all(&two);
        assert_eq!(e.iter().map(|w| w.0.as_str()).collect::<Vec<_>>(), ["b", "c"]);
        assert!(
            e[0].1.contains("line 8, column 1") && e[0].1.contains("colour") && e[1].1.contains("line 13"),
            "{e:?}"
        );
        // Also those found later, and those for all groups first.
        let e = all(&format!("threads = \"x\"\n{two}"));
        assert_eq!(e.iter().map(|w| w.0.as_str()).collect::<Vec<_>>(), ["", "b", "c"]);
        let e = all(&format!(
            "{good}{}{}",
            group("b", 1, ""),
            group("c", 3, "[group.monitor]\npassword_file = \"/nowhere\"")
        ));
        assert_eq!(e.iter().map(|w| w.0.as_str()).collect::<Vec<_>>(), ["b", "c"]);
        assert!(e[0].1.contains("set users in all but one") && e[1].1.contains("/nowhere"), "{e:?}");
        for t in ["surprise = 1", &format!("surprise = 1\n{good}"), "x", &format!("{good}[[group]]\nlisten = \":5\"\n")]
        {
            assert_eq!(all(t)[0].0, "", "{t}");
        }
        assert!(all(&format!("surprise = 1\n{good}"))[0].1.contains("line 1, column 1"));
        // With the right line, also if there are others, and sizes that are a part of the memory.
        let sizes = "[memory]\nlimit = \"1GB\"\n# x\n\n[cache]\nlocal_size = '60%'\n[node]\nsize = \"20%\"\n";
        let e = all(&format!("\nsurprise = 1\n{sizes}{}", group("b", 2, "colour = 1")));
        assert_eq!(e.iter().map(|w| w.0.as_str()).collect::<Vec<_>>(), ["", "b"]);
        assert!(e[0].1.contains("line 2, column 1") && e[0].1.contains("surprise"), "{e:?}");
        assert!(e[1].1.contains("line 14, column 1") && e[1].1.contains("colour"), "{e:?}");
        let e = all(&format!("[fdb]\nmin_ttl = \"1s\"\nsurprise = 1\n{}", group("b", 2, "colour = 1")));
        assert!(e.len() == 2 && e[0].1.contains("surprise"), "{e:?}");
    }

    #[test]
    fn groups_with_mistakes_can_be_left_out() {
        let t = |g: &[String]| format!("{SKIP}{}", g.concat());
        let (a, b, c) = (group("a", 1, ""), group("b", 2, ""), group("c", 3, ""));
        let bad = |n, p| group(n, p, "colour = 1");
        let get = |g: &[String], now: Option<&Config>| {
            read_with(&t(g), now).map(|r| used(&r)).unwrap_or_else(|e| format!("{e:#}"))
        };
        assert_eq!(get(&[a.clone(), bad("b", 2), c.clone()], None), "a:1 c:3 !b");
        assert_eq!(get(&[a.clone(), group("b", 1, ""), group("a", 9, "")], None), "a:1 !b !a");
        // Only groups with a name, and not all of them; nothing else is left out.
        assert!(get(&[bad("a", 1)], None).contains("colour"));
        assert!(get(&[a.clone(), "[[group]]\nlisten = \":5\"\n".into()], None).contains("without a name"));
        assert!(read_with(&format!("surprise = 1\n{}", t(&[a.clone(), bad("b", 2)])), None).is_err());
        assert!(read_with(&t(&[a.clone(), bad("b", 2)]).replace("true", "false"), None).is_err());

        // While they work, nobody suffers from mistakes of others, and the one who made it goes on as before.
        let now = read_with(&t(&[a.clone(), b.clone()]), None).unwrap().0;
        let get = |g: &[String]| get(g, Some(&now));
        assert_eq!(get(&[a.clone(), bad("b", 7)]), "a:1 b:2 !b");
        assert_eq!(get(&[group("new", 2, ""), a.clone(), b.clone()]), "a:1 b:2 !new");
        assert_eq!(get(&[group("a", 2, ""), b.clone()]), "a:1 b:2 !a");
        assert_eq!(get(&[group("a", 2, ""), group("b", 1, "")]), "a:2 b:1");
        // c takes the port that a wanted to leave, but a cannot.
        assert_eq!(get(&[group("a", 2, ""), b.clone(), group("c", 1, "")]), "a:1 b:2 !a !c");
        assert_eq!(get(std::slice::from_ref(&a)), "a:1");
        // What is for all groups is not the mistake of one.
        let e = read_with(&format!("monitor.password_file = \"/nowhere\"\n{}", t(&[a.clone(), b.clone()])), Some(&now));
        let e = Invalid::list(&e.unwrap_err());
        assert!(e[0].server_group.is_none() && e[0].message.contains("for all groups"), "{e:?}");
        // One that turns out not to work.
        let refused = [Wrong::of("b", "no")];
        let s = Situation { now: Some(&now), refused: &refused, node: false };
        let r = Config::parse("x", &t(&[a.clone(), group("b", 8, "")]), |_| {}, &s).unwrap();
        assert_eq!(used(&r), "a:1 b:2 !b");
    }

    #[test]
    fn example_shows_the_defaults() {
        let c: Config = toml::from_str(include_str!("../funcache.example.toml")).unwrap();
        c.check().unwrap();
        assert_eq!(format!("{c:?}"), format!("{:?}", Config::default()));
    }
    #[test]
    fn older_settings_still_work() {
        let old = "[fdb]\ncluster_file = \"x\"\nshare = \"always\"\nmin_ttl = \"3s\"\nmax_size = \"2GB\"\n[shared]\nmin_ttl = \"2s\"\n";
        let mut t = toml::from_str(old).unwrap();
        assert!(renamed(&mut t) && !renamed(&mut t.clone()));
        let c = Config::deserialize(t).unwrap();
        assert_eq!(
            (c.shared.share, c.shared.min_ttl.0, c.fdb.cluster_file.as_deref()),
            (Share::Always, 2_000, Some("x"))
        );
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
        let pg = "protocol = \"postgresql\"\n";
        assert!(ok(pg).is_ok());
        assert!(ok(&format!("{pg}[invalidation]\nenabled = true\nuser = \"x\"")).is_ok());
        assert!(ok("[invalidation]\ndatabases = [\"x\"]").unwrap_err().contains("postgresql"));
        assert!(ok(&format!("{pg}monitor.user = \"x\"")).is_ok());
        assert!(ok(&format!("{pg}backend.compression = [\"zstd\"]")).unwrap_err().contains("so far"));
        let mirror = "[mirror]\naddress = \"x:3306\"\n";
        assert!(ok(&format!("{mirror}user = \"m\"")).is_ok());
        assert!(ok(mirror).unwrap_err().contains("mirror.user"));
        assert!(ok(&format!("{pg}{mirror}user = \"m\"")).is_ok());
        assert!(ok("[mirror]\naddress = \"127.0.0.1:3306\"\nuser = \"m\"").unwrap_err().contains("database itself"));
        assert!(ok(&format!("{two}[mirror]\naddress = \"z:1\"\nuser = \"m\"")).unwrap_err().contains("in each group"));
        assert!(ok(&format!("{pg}quota.request_units = 5")).is_ok());
        assert!(ok(&format!("{pg}user_quota.max_connections = 5")).is_ok());
        // One port for several groups: the user decides.
        let port = "[[group]]\nname = \"a\"\nlisten = \":1\"\n[[group]]\nname = \"b\"\nlisten = \":1\"\n";
        assert!(ok(port).unwrap_err().contains("set users in all but one"));
        assert!(ok(&format!("{port}users = [\"x\"]")).is_ok());
        assert!(ok(&format!("{port}users = [\"x\", \"x\"]")).unwrap_err().contains("in two groups"));
        assert!(ok("quota.request_units = 2000000000").unwrap_err().contains("at most"));
        let q = ok("[user_quota]\nmax_connections = 5\n[user_quotas.x]\nlocal_size = \"1MB\"").unwrap();
        let q = q.user_quota.with(&q.user_quotas["x"]);
        assert_eq!((q.max_connections, q.local_size.unwrap().0), (Some(5), 1 << 20));
        let text = serde_json::to_string(&Quota { request_units: Some(1500), ..q }).unwrap();
        assert_eq!(text, r#"{"local_size":"1MB","max_connections":5,"request_units":1500}"#);
        assert_eq!(serde_json::from_str::<Quota>(&text).unwrap().request_units, Some(1500));
        let zero: Quota = toml::from_str("max_connections = 0\nshared_size = \"0\"").unwrap();
        assert_eq!(zero.effective(), Quota::default());
    }
}
