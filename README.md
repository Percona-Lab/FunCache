# FunCache

**The AI-native, multi-tenant, multi-protocol caching tier.** One cache that all applications of a company can share, for MySQL, MariaDB, PostgreSQL and MongoDB. Applications connect to it as if it were the database. Open source, written in Rust.

**[Website](https://percona-lab.github.io/FunCache/)** · **[Download](https://github.com/Percona-Lab/FunCache/releases)** · **Compared with other proxies:** [MySQL](docs/compare/mysql.md), [PostgreSQL](docs/compare/postgresql.md), [MongoDB](docs/compare/mongodb.md)

![Three tenants with different databases. Each application server has a FunCache with a local cache. All of them share a tier of cache nodes, in which every tenant has a limit. An AI assistant is connected through MCP](docs/assets/shared-tier.svg)

- **Multi-tenant**: teams, applications or customers share one caching tier, and each gets [limits of its own](docs/tenants.md): cache size, query volume, load on the database, connections. What each one uses is always counted.
- **Two tiers**: a small local cache on each application server for the queries where every microsecond counts, and [cache nodes](docs/shared-cache.md) that share the results of expensive ones. Or [the shared tier only](docs/deployment.md#central-proxies), with nothing installed on the application servers.
- **Multi-protocol**: the same program, rules, limits and cache nodes for MySQL, MariaDB, PostgreSQL and MongoDB.
- **AI-native**: a built-in [MCP server](docs/mcp.md) with which an assistant finds what is worth caching, explains, and sets rules and limits, and skills that teach it to use the cache in your code.

One FunCache for one database works as well, without cache nodes. The rules and the list of nodes are in FoundationDB when several share them.

This page describes it for MySQL and MariaDB. [PostgreSQL](docs/postgresql.md) and [MongoDB](docs/mongodb.md) have pages of their own; most of this page applies to them as well.

> **Status: early and experimental.** It was designed, written and tested with an AI assistant and has only been
> spot-checked by a person. It may contain mistakes. Do not put it in front of a production database yet.
> Please report what you find as an issue.

## What it does

- **Decides what to cache** by a comment in the query, by query pattern, by user, or by how old the data of each
  table may be.
- **Notices changes**: optionally follows the [binary log](docs/invalidation.md), so that results end when their data changes. Where that
  is not required, a minimum TTL keeps results of busy tables useful.
- **Runs a query once** when many clients ask for the same missing result. The others wait for that one answer,
  also across proxies.
- **Refreshes popular results before they expire**, so nobody pays for the miss. Those that save the most waiting come first, and only as many at once as the database takes.
- **Knows no passwords.** Logins are checked by the server itself, so new users and changed passwords need no
  work on the proxy.
- **Shows whether it helps**: database time saved, response times, what each tier and each refresh contributed, and
  which other queries are worth caching. With Prometheus metrics and a Grafana dashboard.
- **Follows the primary and reads from replicas** with MySQL and MariaDB replication, Group Replication, Galera, PostgreSQL streaming replication and MongoDB replica sets, after
  setting nothing but a monitoring account. The lag of a replica counts as part of a result's age.
- **Handles bad queries without a change in the application**: block a query pattern, limit how many of it run at once, or give it more or less time than
  others. [Rules for queries](docs/query-rules.md), also for AI assistants.
- **Serves many [tenants](docs/tenants.md)** with one set of proxies: a port, rules, limits for cache size and query volume, and usage figures for each server group,
  or for each user of a shared server.
- **Protects the database** from single users or applications: limits for queries at the same time, database time and run time, which
  [MySQL does not have by itself](docs/server-groups.md#limits-of-the-database). Off by default, with a trial mode.
- **Works with AI assistants**: a built-in [MCP server](docs/mcp.md) to look at the cache and change it, and skills that teach them to use it
  in your code.
- **Fits more into memory** if you want: results compressed with LZ4 or zstd [when memory gets short](docs/design.md#compressed-results), except the most used ones.
- **Tests another server with real load**: optionally sends copies of all SELECTs, or of the misses, with their transactions, to a second server or cluster, on many connections and without
  holding up clients. See [mirroring](docs/mirroring.md).
- **Handles many connections**: tested with [100,000 clients](docs/connections.md) at 12 KB each. The server has to carry them too.
- **Keeps rules in one place.** With FoundationDB a rule or flush made on one proxy applies to all of them.

## Quick start

Take the program for your system from the [releases](https://github.com/Percona-Lab/FunCache/releases). It runs on Linux for x86-64 and ARM: RHEL 9, Debian 11, Ubuntu 22.04, Amazon Linux 2023, and later.

```sh
V=27.1.1
curl -fL https://github.com/Percona-Lab/FunCache/releases/download/v$V/funcache-$V-linux-$(uname -m).tar.gz | tar xz
cd funcache-$V-linux-$(uname -m)
cp funcache.example.toml funcache.toml      # set backend.address
./funcache serve -c funcache.toml
mysql -h 127.0.0.1 -P 3307 -u app -p
```

The files ending in `-foundationdb` are for several proxies that share rules and results. They need Ubuntu 22.04, Debian 12 or later, and the
[FoundationDB client library](https://github.com/apple/foundationdb/releases), [8.0 or 7.4](docs/shared-cache.md#which-version-of-foundationdb), the same as the servers.

**To build it**, you need Rust 1.89 and a C compiler: `cargo build --release --no-default-features`. Without that option, also libclang and the FoundationDB client library.

Nothing is cached until a rule or a comment says so.

**For several application servers**: a small FunCache on each, reached through a Unix socket, answers fast queries from its own memory. Cache nodes behind them share the results of expensive queries, and each of those runs once for
all servers. Nodes can be added, removed and lost [while everything runs](docs/shared-cache.md). FunCache finds out by itself which ones are worth it. [How to set it up, and what to expect](docs/deployment.md). A query that is not in the cache takes about 0.03 ms longer: [measured beside other proxies](docs/latency.md).

## Choosing what to cache

| Rule | Example | Meaning |
|---|---|---|
| Comment | `SELECT /* sqlcache: ttl=30s */ ...` | Cache this query. Also `min_ttl=5s`, `off`, `refresh`, `prefetch=off`. |
| Session | `SET @sqlcache = 'ttl=30s'` | Cache the queries of this connection from now on. [More below](#settings-of-a-session). |
| Query | `funcache set query 2c0c9e3f7a514b7e --ttl 1m` | Cache every query of this pattern, whatever its values. |
| User | `funcache set user reports --ttl 10s` | Results for this user may be up to 10 s old. |
| Table | `funcache set table shop.products --ttl 5m` | Data of this table may be up to 5 min old. |

- A query rule can do more than caching: [block the query, or limit how many run and for how long](docs/query-rules.md).
- A comment wins over a query rule, a query rule over the setting of the session, and that over user and table rules.
- Table rules cache a query if **every** table in it has a rule. The shortest time counts.
- With a user rule or a setting of the session, the table rules act as limits: the shorter time counts.
- `--ttl 0` means never. `--hard` makes a table's limit apply to query rules and comments too.
- User and table rules and settings of a session skip queries with `NOW()`, `RAND()` and similar, queries without tables, and system
  tables. A comment or query rule can still cache those.
- Never cached: locking reads, anything using session or user variables, `LAST_INSERT_ID()` and similar, and queries that
  the proxy cannot analyse. Results with [warnings](docs/design.md#warnings) are cached if these only depend on the data and the query.

`-- sqlcache: ttl=30s` at the start of a line works as well. How to add such a comment with SQLAlchemy, Django, Rails, Laravel, TypeORM, GORM, Hibernate,
Entity Framework and others is [here](skills/funcache-in-code/references/frameworks.md).

There is no standard for such comments; `sqlcache:` is deliberately not tied to this product, and other tools are
welcome to use it. Some clients and drivers remove ordinary comments, for example `mysql --skip-comments`. With those, write
`SELECT /*+ sqlcache: ttl=30s */ ...`, which they keep. ProxySQL's `/*+ ;cache_ttl=5000 */` (milliseconds) works too. FunCache
removes cache hints in `/*+ */` before the query goes to the server, which would otherwise warn about an unknown optimizer hint.
Put real optimizer hints in a comment of their own; they are passed on.

### Settings of a session

For a report, a job or a page whose queries you do not want to change one by one:

```sql
SET @sqlcache = 'ttl=30s, min_ttl=5s';   -- MySQL, MariaDB
SET sqlcache.hint = 'ttl=30s';           -- PostgreSQL; also SET LOCAL, and options=-csqlcache.hint=ttl=30s when connecting
SET @sqlcache = 'off';                   -- nothing from the cache in this session, except for queries with a comment
SET @sqlcache = NULL;                    -- back to the rules
```

The words are those of the comment, without `refresh`. The setting ends with the session, or when it is reset, as a connection pool does. With a pool that does not reset connections,
the next user of the connection has it too. Give the value as a text in the statement: a value that FunCache cannot read there, such as an expression or a parameter, counts as no setting.
Sessions with different settings share their results. Without FunCache, these are ordinary variables that do nothing.

## Results that end when their data changes

```toml
[invalidation]
enabled = true
user = "funcache_log"         # may read the binary log
password = "..."
```

FunCache then follows the changes on the primary like a replica, for each server group on its own, and a result is not used any more once one of its tables has changed. The TTL is only the upper
limit. For tables that change all the time, `min_ttl` says how long a result may be used all the same:

```sql
SELECT /* sqlcache: ttl=10m, min_ttl=5s */ count(*) FROM orders WHERE state = 'open'
```

[How to turn it on, what to check first, and what can still be out of date](docs/invalidation.md).

If you cannot give FunCache access to the log, `writes = true` instead of `enabled = true` ends results when a write **passes through FunCache**. It needs no account and no setting on the server, but
[does not see writes that take another way](docs/invalidation.md#without-the-log-writes-through-funcache).

## Is it worth it?

Run the application through the proxy for a while, even without any rule, and ask:

```
$ funcache report --since 1h
61.1% of 178,824 queries were answered without the database.
The database worked 79.9 s, instead of 6.3 min without the cache: 78.9% saved.

  Answers from             queries            data   median      95%      99%
  local cache              106,453  59.5%  17.9 MB  0.03 ms  0.05 ms  0.17 ms
  shared cache               2,739   1.5%   913 KB  0.87 ms  4.47 ms    17 ms
  shared a running query        64   0.0%    12 KB  4.77 ms    19 ms    40 ms
  database, not in cache    20,082  11.2%   8.9 MB  3.88 ms    11 ms    20 ms
  database, not cacheable   49,485  27.7%  11.5 MB  1.36 ms  4.47 ms  4.93 ms

Refreshes ahead of expiry
  531 done, 189 ms of database time; 97.4% returned the same result as before
  Used:   329 (66.9%). They gave 903 answers and saved clients 121 ms of waiting
  Unused: 163 (33.1%) on this proxy. They cost the database 54 ms for nothing
...
Worth caching
  id                 calls      avg  with ttl  cached  outdated  would save  query
  63066f99da9e708c  16,335  2.22 ms       10s   42.7%      3.7%      15.5 s  select * from items where name = ?
  If results may be that old:
    funcache set query 63066f99da9e708c --ttl 10s
```

[Reports and monitoring](docs/monitoring.md) explains the numbers, the Prometheus metrics and the
[Grafana dashboard](contrib/grafana/funcache.json).

Other commands: `explain "SELECT ..."` (would it be cached, and why not), `status`, `changes`, `servers`, `groups`, `users`, `usage`, `rules`, `unset`, `suspend`, `flush --all | --table db.t | --query id`. They use the HTTP interface
on `admin.listen`.

## What to expect from cached results

- Age is counted from the start of the query that produced the result. It is at most the TTL, except that
  clients waiting for a running query get its result even if it took longer than the TTL.
- A session never sees a result older than its own last write to one of the tables. Other sessions may, within
  the TTL, or until the change arrives if FunCache [follows the changes](docs/invalidation.md). Writes made by triggers, or through a view to its
  base tables, are not recognized as the session's own.
- Every user has a private cache. Users in the same `--group` share results, so give a group only to users with the
  same privileges: **the server is not asked again on a hit**. Revoked privileges take effect when results expire, or at once if FunCache
  [follows the changes](docs/invalidation.md#revoked-privileges).
- Sessions with different settings (time zone, character set, SQL mode, ...) do not share results. After `CALL` or
  `EXECUTE` a session is not served from the cache until it is reset, since these can change anything.
- With `autocommit=0`, the server starts a transaction, and its consistent snapshot, with the first statement that it gets. An answer from the
  cache does not start one. Inside a transaction, nothing comes from the cache by default.
- A stored function called in a query is assumed to only read. Do not cache queries whose functions write.
- After a hit, `FOUND_ROWS()` still describes the last query the server ran. `SHOW WARNINGS` and the like are right.

## Users and passwords

The proxy greets the client, opens a server connection in the client's name, and passes the server's own challenge
to the client. It never stores a password or a hash. The usual login methods of MySQL, Percona Server and MariaDB work,
also PAM and two factors; [which ones, and what they need](docs/connections.md#login-methods). Three consequences:

- The server sees the proxy's address. Accounts such as `'app'@'10.0.0.5'` must allow the proxy, and proxies that
  share a cache should match the same accounts.
- With TLS from the client and none to the server, the proxy handles the password in memory for a moment during
  the first `caching_sha2_password` login, to encrypt it for the server.
- MariaDB clients check the certificate by default since 11.4. They refuse the one that FunCache makes for itself, so
  [give it one](docs/connections.md#mariadb-clients-and-certificates).

Prefetching needs a connection with the right privileges and no password. It uses, in this order: the account in
`[prefetch]` if set, an idle pooled connection of the same user, or an idle client connection of the same user
for queries up to `borrow_max`. A client that sends a query while its connection is borrowed waits for the
refresh to finish.

## Replicas, failover, several databases

```toml
[backend]
address = ["db1:3306", "db2:3306"]
[monitor]                     # an account that sees the replication status
user = "funcache_mon"
password = "..."
[reads]
listen = "0.0.0.0:3308"       # sessions on this port read from replicas
```

The normal port always leads to the primary. When another server becomes the primary, FunCache follows, and clients connect
again. It does not do the failover itself, and it does not split one session between servers. `[[group]]` adds more databases to the
same proxy, each at its own port, or at the same one with the user deciding. See [several servers, replicas and server groups](docs/server-groups.md).

Every server group and every user is counted: request units (what the cache does for them), memory, storage, connections, database time saved.
Nothing is limited by default. [Limits](docs/server-groups.md#tenants-usage-and-limits) can be set for groups, for users, or both, and changed while running;
`funcache usage` has the records by hour.

## AI assistants

```sh
claude mcp add --transport http funcache http://127.0.0.1:3380/mcp      # or: codex mcp add funcache --url http://127.0.0.1:3380/mcp
npx skills add Percona-Lab/FunCache                                    # in the repository of your application
```

Then ask, for example, which queries are worth caching, or why one is not cached. In Claude Code, the skills are also a plugin:
`/plugin install funcache --marketplace Percona-Lab/FunCache`. See [MCP server and skills](docs/mcp.md), also for giving an assistant read access only.

## Connection pooling

By default every client connection has its own server connection. With `pool.enabled = true`, server connections of
departed clients are reset and reused for new logins, and the server checks the password again. This helps
applications that connect for every request. Sharing one server connection among several active clients is not
implemented.

## Not there yet

Keeping client connections through a failover; multiplexing; query attributes in the client protocol.

Possible later, if measurements of real applications show that it is worth it:

- **Refreshing as often as the data really changes.** Most refreshes return the same result as before. A result that never differs could be refreshed less often, and one whose data has just changed at once,
  before anybody asks. Both save waiting or load, and both can waste queries. [`tools/capture.py`](tools/capture.py) is there to model this on recorded traffic first.
- **Removing outdated results early.** When a table changes, its results are not searched for: each is checked when somebody asks for it, so no client gets an outdated one. Until then it takes memory, up to the end of its TTL or until it is
  evicted. The pass that [moves results together](docs/design.md#memory) sees them all and could drop those that are outdated, also when the cache is full, but not before their `min_ttl`. Worth it with long TTLs and tables that change often.
- **A memory pool of our own, with huge pages**, instead of the general allocator. Measured with a cache of 1 GB: it could save about 5% of the memory, and huge pages made no measurable difference. That may be different with 32 GB.

## Versions

A version is the year, the month, and the number of the release in that month: `27.1.5` is the fifth release of January 2027, and `27.2.1` the first of February. So it tells how old a proxy is.
`funcache --version` prints it, and `funcache status`, the log at the start and the metric `funcache_info` have it for a running proxy. They also show the hash of the source tree that it was built from:

```
funcache 27.1.5 (tree 5f0c…)          a release
funcache 27.1.6-dev (tree 91be…)      a development build, on the way to 27.1.6
```

`git log --format='%h %T' | grep 91be` finds the commit. If files were changed after it, the version says `with changes`.

**What changed**, and what to do before an upgrade, is in the [release notes](docs/releases.md).

With a change that users notice, add to the newest section of `docs/releases.md`, called *Next release* until its number is known. Say first what the reader notices, then the setting or command, word for word, with its default and a link; for a fix, what went
wrong and when. *Before you upgrade* answers its three questions in every release. For a release, give that section the version and the date, put the number into the commands of [Quick start](#quick-start), and push a tag such as `v27.1.5` with the same number as `Cargo.toml`: [a workflow](.github/workflows/release.yml) builds and publishes it. Then put the next number into `Cargo.toml` and `.claude-plugin/plugin.json`; `cargo build` updates `Cargo.lock`.

## Tests

```sh
cargo test
# A throw-away server: the suite creates and drops users and schemas.
MYSQL=127.0.0.1:3306 MYSQL_ROOT=root:pw FDB_CLUSTER_FILE=/etc/foundationdb/fdb.cluster tests/integration/run.py
# Real replication in Docker: classic (MySQL), mariadb, group or galera
tests/integration/topology.py classic
tests/integration/postgresql.py   # PostgreSQL: connections
tests/integration/pgcache.py      # PostgreSQL: caching
tests/integration/pgchanges.py    # PostgreSQL: following changes
tests/integration/pgtopology.py   # PostgreSQL: three servers, failover, reading from replicas
tests/integration/mongo.py one    # MongoDB: a single server; rs = replica set, sharded = sharded cluster
tests/suites/mongo/run.sh URI DIRECT 1 # drivers for Node.js, Go and Java, through FunCache and past it
tests/integration/image.sh IMAGE  # the container image: see docs/running.md
tests/integration/mongotopology.py # failover, secondaries, several mongos
tests/integration/logins.py mysql      # or percona, mariadb: every login method, with and without TLS on each side
# Caching hints in frameworks, in Docker; the variables are explained in the file
tests/frameworks/run.sh python node ruby php go java dotnet
```

The [test suites of MySQL and MariaDB](tests/suites/README.md) also run through FunCache, next to a plain server, and every reply is compared.

The integration tests need `pymysql`, `mysql-connector-python`, `cryptography` and `pynacl`.

The [website](https://percona-lab.github.io/FunCache/) is made from `docs/`: `pip install -r site/requirements.txt && mkdocs serve`. [`site/compare.py`](site/compare.py) fills in the tables and charts of the comparison pages.

More: [where to run it](docs/deployment.md), [the shared cache](docs/shared-cache.md), [starting, stopping and containers](docs/running.md), [what it adds to a query](docs/latency.md), [reports and monitoring](docs/monitoring.md), [many connections](docs/connections.md), [MCP server and skills](docs/mcp.md), [several servers and server groups](docs/server-groups.md), [design](docs/design.md), [release notes](docs/releases.md), [all settings](funcache.example.toml).

Licensed under [Apache 2.0](LICENSE).
