# Release notes

What changed in each release of FunCache, newest first, for people and for AI assistants. The number tells when a release was made: `27.1.5` is the fifth of January 2027.

**To upgrade,** find your version with `funcache --version`, or `funcache status` for a running proxy, and read *Before you upgrade* of every release after it, up to the one you install.

Each release has the same parts, and leaves out those with nothing to say:

| Part | What is in it |
|---|---|
| Before you upgrade | always there: do proxies and cache nodes of both versions work together, do rules stay, do old settings still work, and what to do |
| New | what you can do now, and how to turn it on |
| Changed | what behaves differently without your doing |
| Fixed | what went wrong, by what you would have seen |
| Security | fixed weaknesses, and libraries with such fixes |
| Known problems | what we know and have not solved |

An assistant that is connected to FunCache reads the notes up to the version of its proxy as the MCP resource `funcache://docs/releases`. Those of later releases are in
[this file on GitHub](https://github.com/Percona-Lab/FunCache/blob/main/docs/releases.md).

**What we promise about versions,** from 27.1.2 on, and what each release is tested for before it is published:

- Proxies and cache nodes of two releases that follow each other work together, so they can be replaced one after another, in any order. They share results, rules and limits. Should a release change the protocol of the cache nodes, *Before you upgrade* says so: then each proxy only uses the nodes of its own kind, without errors, and new results have to be made once.
- A release reads what the one before it has written into FoundationDB. And the one before can go on, or be installed again, while or after the new one runs. What a newer version has written and an older one does not know, it leaves alone.
- A format in FoundationDB that the release before could not read would be used only one release later, or when you ask for it with a command that *Before you upgrade* names. Until now there is none.

`funcache --version --json` is for programs: `wire` is the version of the protocol of cache nodes, and `state` that of the data in FoundationDB. If they are the same, two versions fit together. Also there are `version`, `tree` (the source), `fdb_client` (the version of the client library on this machine), `fdb_api` (what it has to support) and `protocols`. If you skip releases, read the notes of all of them.

A new version of FunCache ends the connections of the proxy that it replaces, and its local results are gone. So replace proxies one after another, at a time when the database can take the additional queries.

## 27.1.4 (not released yet)

### Before you upgrade

Nothing to do. Proxies and cache nodes of 27.1.3 and this version work together; rules and settings stay.

## 27.1.3 (2027-01-02)

### Before you upgrade

Nothing to do. Proxies and cache nodes of 27.1.2 and this version work together; rules and settings stay. If you want `skip_invalid_groups`, put it into the configuration only after the last process of 27.1.2 is gone, or use the variable: see below.

### New

- **Which server group has the mistake?** When a configuration is refused, `config` in `GET /v1/state` and `funcache status` has `error_group`, and `errors` with all mistakes that were found, not only the first. `funcache check` shows all of them, too. [More](running.md#changing-the-configuration).
- **One tenant's mistake need not stop the others:** with `skip_invalid_groups = true`, a proxy starts without the groups that are wrong, and after a change they go on with the settings that they had. Each is the problem `GroupInvalid`. Off by default. Also as `FUNCACHE_SKIP_INVALID_GROUPS=true`, for a file that older versions still read: 27.1.2 refuses a file with a setting that it does not know. [More](running.md#one-tenants-mistake).
- **AI assistants see every problem:** the MCP tool `overview` begins with all problems and their codes, such as `MemoryShort` or `CertificateExpiring`, and says whether the configuration is in use. The pages about many connections, PostgreSQL, MongoDB and MCP can be read there as well.

### Changed

- Of replicas with equally few sessions, a proxy takes a random one, and not always the first. With many proxies that have few sessions each, one replica had most of them.

### Fixed

- With `reload_interval`, a changed configuration that could not be used was not tried again. So if it named a file that came a little later, such as `monitor.password_file`, the old settings stayed in use until somebody asked for a reload.
- An empty variable such as `FUNCACHE_ADMIN=` or `FUNCACHE_CA=` counts as not set. Templates often write that, and commands failed with it.
- With a size such as `"60%"` in `cache.local_size` or `node.size`, errors in the configuration named a wrong line.

## 27.1.2 (2027-01-02)

### Before you upgrade

With `[monitor]`, look at `backend.address`: a name there that leads to several addresses now means several servers, which must belong to the same cluster. Otherwise there is nothing to do.

Proxies and cache nodes of 27.1.1 and this version work together; rules and settings stay. While both run with a shared cache, a client of an old proxy can get a result with warnings, and `SHOW WARNINGS` there does not know them.

Once rules have owners, 27.1.1 still shows and changes them as if they had none, and it does not know of emergencies for such rules. So use owners when all proxies have this version.

Queries with a comment between two words, such as `SELECT /* page 7 */ a`, have a new key in the cache: their shared results are not found once.

`funcache` works with the client libraries 7.4 and 8.0 of FoundationDB, so there is no need to upgrade FoundationDB.

### New

- **[One caching tier for many tenants](tenants.md)**: how applications, teams or customers share a cache, which limits each can have, and what is not separated. Assistants read it as `funcache://docs/tenants`.
- **Health checks:** `/livez` and `/readyz` on a port of their own, for proxies and cache nodes, and there also `/metrics` if you want: `[health]`. [More](running.md#health-checks).
- **Proxies can be replaced without failed transactions:** after the signal to stop, connections end when they have finished what they do: `[shutdown]`, with `delay` and `drain`. [More](running.md#stopping-without-failed-transactions).
- **Passwords, users and tokens from files** that can change without a restart: `password_file`, `user_file`, `token_file`, `read_token_file`. [More](running.md#passwords-and-tokens-from-files).
- **Most settings change without a restart,** and connections stay: `funcache reload`, SIGHUP, `POST /v1/reload`, or by itself with `reload_interval`. Server groups can come and go. A wrong file changes nothing. Certificates are read again as soon as their files change. [More](running.md#changing-the-configuration).
- **`funcache check -c FILE`** says whether a configuration is valid.
- **Rules with an owner,** for programs that set rules from files in Git: they change only their own, and live changes of them are refused unless forced. Suspending users and blocking queries always works. `admin.live_rules`, `If-Match`. [More](managed-rules.md).
- **Rules for queries by their text** instead of the id: `funcache set query --sql "…" --database shop`.
- **`funcache export`, `import` and `purge`:** keep rules in a file, and remove what FoundationDB has of a server group that is gone, so that a new one with its name starts empty. [More](managed-rules.md#when-a-server-group-is-gone).
- **`GET /v1/state`**, also `funcache state`: the state of a proxy or cache node for programs, in a form that stays, with codes for what is wrong. The metric `funcache_problems` has the same codes for alerts. [More](running.md#state-for-programs).
- **A database name with several addresses,** such as a headless Service of Kubernetes: with `[monitor]`, each address is a server, and servers come and go without a change of the configuration. [More](server-groups.md#the-monitoring-user).
- **Memory within a container limit:** with `memory.limit = "auto"`, FunCache knows the limit of its container and does less before it is reached, instead of being killed: first its caches get smaller, and only at last it refuses new connections. `cache.local_size` and `node.size` can be a percentage such as `"60%"`. [More](running.md#memory-in-a-container).
- **`funcache_load`** for adding and removing proxies automatically: processor time and connections as a part of what the proxy may use. [More](running.md#state-for-programs).
- **Galera: all proxies write to the same node,** also those that start later. They agree on it in FoundationDB. Until now, a proxy that started after a failover could take another node than the rest. `backend.writer = "first"` always uses the first usable node of the list instead. [More](server-groups.md#one-primary-with-replicas).
- **A promise about versions:** which ones work together, and that you can go back. [Above](#release-notes). `funcache --version --json` has the versions of the protocol and the data for programs.
- **Ctrl-C and query timeouts work behind a load balancer:** a proxy that gets a `KILL` or a cancel request for a connection of another proxy passes it on; for MySQL and MariaDB with FoundationDB. [More](connections.md#ending-queries-with-several-proxies).
- **MongoDB: `loadBalanced=true`** in the connection string, which clients need if several proxies are behind one address. [More](mongodb.md#several-proxies-behind-one-address).
- **Logs as JSON,** with the server group, user, server and connection in fields of their own: `FUNCACHE_LOG_FORMAT=json`. And `funcache log` changes how much is in the log without a restart. [More](running.md#logs).
- **TLS for the admin interface, metrics and health checks:** `[admin.tls]`, `[health.tls]`. The commands take `--admin https://…` and `--ca`. TLS to FoundationDB is now tested and described. [More](running.md#tls-for-the-admin-interface-and-foundationdb).
- **Connections can have a maximum age,** so that connection pools also use proxies that were added: `connection_max_age`. [More](connections.md#proxies-that-were-added).
- **Proxies can have a name:** `name` or `--name`, by default that of the host.
- **`funcache status` shows the versions of FoundationDB,** of the library and of the servers.
- **A cluster file of FoundationDB that is read-only:** FunCache uses a copy in `fdb.state_dir`. [More](running.md#the-cluster-file-of-foundationdb).
- **FoundationDB 8.0** is supported, and recommended for new clusters. 7.4 works as before. [More](shared-cache.md#which-version-of-foundationdb).
- **Cache nodes have a name** apart from their address, `node.name` or `--node-name`, so that a node whose address changes has the same results again. [More](shared-cache.md#settings). Without it, nothing changes. Set names only when all proxies have this version: older ones take the address for the name, so that old and new proxies look for a result at different nodes.
- **`/readyz` of a cache node waits until it has its results back** from the other nodes, at most `node.ready_wait`. So nodes can be replaced one after another without losing results. [More](running.md#health-checks).
- **Small cache nodes keep more:** nodes of less than about 2 GB threw out results while they still had room, above all large ones.
- **A cache node that stops** hands over first what saves the database most time, says in the log how much it could not hand over, and does not wait if all others stop as well.
- **A `Dockerfile`** for an image that runs as any user with a read-only file system. [More](running.md#the-container-image).
- **Metrics of a cache node** that runs by itself: `funcache_node_bytes` and others, on the port of `[health]`.

### Changed

- **With `[monitor]`, a name in `backend.address` that leads to several addresses** means several servers now; before, each connection went to the first that answered. So it must not lead to servers of different clusters.
- **Connection ids** that MySQL clients get begin at a random number, and with FoundationDB they are unique among all proxies.
- **Results with warnings are cached** (MySQL, MariaDB), if the warnings only depend on the data and the query, such as a truncated value or a division by zero. Until now they never were, although you had asked for it. `SHOW WARNINGS` gives the right ones after a hit. To switch it off: `with_warnings = false` in `[cache]`. [Which ones, and how](design.md#warnings).
- **PostgreSQL: less processor time for results from the cache,** in our test about 21 to 22 µs instead of 25 µs for each. What a query may do and where its tables are is no longer worked out again each time, also for MySQL queries with a comment.
- **Much less memory when many clients read large results slowly:** the large results that are being collected take at most a quarter of `local_size` together. With 250 slow clients and a cache of 64 MB, the process grew by 177 MB instead of 993 MB. What does not fit is passed on without being cached.

### Fixed

- **No primary after a very fast failover** (MySQL, MariaDB): if another server was promoted within about a second after the crash of the primary, before FunCache had noticed the crash, and no replica followed it, FunCache took it for a former primary and did not use it. 27.1.1 has this fault.
- **The result of another query,** if two queries only differed in a comment that separated two words, such as `SELECT a/**/b` and `SELECT ab`: they had the same key in the cache. 27.1.1 has this fault.
- **A cache node, and a proxy with a `[node]` section, ended when FoundationDB was away at the start.** They wait now, and the proxy serves its clients meanwhile.
- **An empty or incomplete cluster file of FoundationDB** is waited for now with `[health]`, like a missing one. Some programs make the file first and fill it in later.
- **`SHOW WARNINGS` and `@@warning_count` after a result from the cache** could give the warnings of an older statement of the same connection. This also holds for a query of a client whose idle connection was used for a refresh in between.
- **Outdated results of queries with `WITH`,** if a name that it defines is also the name of a table, and the query reads that table in another part. Changes of this table, also by the same session, did not end the result before its time to live. 27.1.1 has this fault.
- **PostgreSQL: outdated results after `WITH t AS (...) INSERT INTO t ...`,** also `UPDATE` and `DELETE`, if the table has the same name as a part of the `WITH`. With `invalidation.writes`, the write did not end results of that table. 27.1.1 has this fault.
- **Clients that read slowly held up others that wanted the same large result.** If a result turns out too large to be cached, the waiting clients run the query themselves, at most `max_same_query` at a time. Each now counts only until its answer begins, not until its client has read everything.
- **With `invalidation.writes`, an outdated result after a write:** if several clients wrote to the same table within about a millisecond on a busy machine, a result from just before one of these writes could be used again, until the next write to the table or the end of its time to live. 27.1.1 has this fault. Following the log of the server (`invalidation.enabled`) is not affected.
- **Deleted rows in results after `DELETE FROM a USING t AS a ...`** (MySQL, MariaDB): FunCache took the alias for the table. With `invalidation.writes`, results of the table stayed until the end of their time to live; with the log, the session that deleted could still get them for a moment. 27.1.1 has this fault.

## 27.1.1 (2027-01-01)

The first release with a number, and with programs to [download](https://github.com/Percona-Lab/FunCache/releases). FunCache is experimental: do not put it in front of a production database yet.

### Before you upgrade

This is for those who have run a build from the source. Such builds say `0.1.0`, whatever their age.

| | |
|---|---|
| Proxies and cache nodes of both versions together | not tested for builds from before. Replace all of them at once |
| Rules and limits | stay, in FoundationDB or in the file `policy.file` |
| Settings | FunCache does not start with settings that it does not know and names them. Compare yours with [`funcache.example.toml`](../funcache.example.toml) |

Since December 31, 2026 shared results are in the memory of [cache nodes](shared-cache.md) and no longer in FoundationDB, which keeps only rules and the list of nodes. Who shared results before needs at least one cache node.

### New

Everything, as this is the first release. In short:

* **Caching** by a comment in the query, by query pattern, user or table: [choosing what to cache](../README.md#choosing-what-to-cache).
* **Rules for query patterns that hurt the server,** without a change to the application: refuse them, limit how many run at once, or give them their own time limit, longer or shorter than the default:
  `funcache set query ID --blocked true`, `--database-running 2`, `--database-timeout 10m`. Nothing is limited by default: [query rules](query-rules.md).
* **Results that end when their data changes:** `[invalidation]`, off by default: [following changes](invalidation.md).
* **Queries by primary key stay when other rows change:** with `[invalidation]` and the log, `WHERE id = 5` ends only with row 5, in MySQL, MariaDB and PostgreSQL. Nothing to switch on; what is cached stays your choice, and a change still takes a moment to arrive: [queries for single rows](invalidation.md#queries-for-single-rows).
* **MongoDB**, experimental, tested with MongoDB 7.0 and 8.3 and Percona Server for MongoDB 8.0: `protocol = "mongodb"` caches `find`, `aggregate`, `count` and `distinct`, by comment or rule. With `[invalidation]`, results end when their data changes, also in sharded clusters, and those for one `_id` only when that document does. Failover and a port for reading from secondaries need no account. [How to, and what is missing](mongodb.md).
* **Several servers:** failover, reading from replicas, limits for groups and users: [server groups](server-groups.md).
* **Shared results** on [cache nodes](shared-cache.md).
* **Copies of the real load** for another server, of MySQL, MariaDB, PostgreSQL or MongoDB: `[mirror]`, off by default: [mirroring](mirroring.md).
* **PostgreSQL**, experimental: `protocol = "postgresql"`: [what works](postgresql.md).
* **To see whether it helps:** `funcache report`, [metrics and a dashboard](monitoring.md), an [MCP server and skills](mcp.md).
* **Versions:** `funcache --version`, `funcache status` and the metrics tell the release and the hash of its source: [versions](../README.md#versions).
* **[Comparisons](compare/index.md)** with other caching proxies for MySQL, PostgreSQL and MongoDB, and a [website](https://percona-lab.github.io/FunCache/).

### Changed

* `funcache set query ID` changes only what you name; the rest of the rule stays. To take one setting back: `--min-ttl default`.

### Fixed

* **Large caches:** while a cache of many GB filled up, or millions of results expired at once, single queries could wait up to 0.3 s. Expired results are now removed by a thread of their own, in small steps.
* **PostgreSQL:** if a partition was attached or created and then detached or dropped within about a second, results of the partitioned table could keep its rows until they expired.

### Known problems

What is missing is in the [README](../README.md#not-there-yet).
