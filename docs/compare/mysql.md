# MySQL and MariaDB: FunCache, ProxySQL, MaxScale, ReadySet

[How these pages were made](index.md#how-to-read-these-pages). FunCache is ours, and experimental.

## Features

🟢 does most, 🔻 does least, in our judgement; unmarked where it is a matter of taste or the difference is small. "–": not found in the documentation.

| | FunCache 27.1 | ProxySQL 3.0, 3.1 | MaxScale | ReadySet (December 2026) |
|---|---|---|---|---|
| **[License](index.md#licenses)** | 🟢 **Open source:** [Apache 2.0](https://github.com/Percona-Lab/FunCache/blob/main/LICENSE) | 🟢 **Open source:** [GPL 3](https://github.com/sysown/proxysql/blob/v3.1/LICENSE) | 🔻 Up to 24.02 **source available:** [BSL 1.1](https://github.com/mariadb-corporation/MaxScale/blob/24.02/LICENSE.TXT); free in production with fewer than three servers. Newer ones **commercial**, [without public source](index.md#licenses) | 🔻 **Source available:** [BSL 1.1](https://github.com/readysettech/readyset/blob/main/LICENSE); free in production up to 2 GB of memory in total |
| **What to cache** | comment in the query, pattern, user, table, setting of the session | [rules](https://proxysql.com/documentation/query-cache/): user, schema, pattern; comment (`cache_ttl`) | all SELECTs, or [rules](https://mariadb.com/docs/maxscale/reference/maxscale-filters/maxscale-cache/cache-rules) by table, column, query, user; variable of the session | statement [`CREATE CACHE`](https://readyset.io/docs/command-reference), [hint](https://readyset.io/docs/concepts/shallow-caching/hint-based-caches) in the query, or all |
| **Results end** | 🟢 after a time, or [when data changes](../invalidation.md), from the binary log | 🔻 after a time; "[writes do not invalidate](https://proxysql.com/documentation/query-cache/)" | after a time; optionally with writes [that pass through](https://mariadb.com/docs/maxscale/reference/maxscale-filters/maxscale-cache) | 🟢 *shallow* caches: after a time. *[Deep](https://readyset.io/docs/concepts/deep-caching)* caches: updated from the binary log, for the queries that they support |
| **Queries by primary key** | 🟢 end only when their rows change | 🔻 – | end with any change of the table | 🟢 deep: updated |
| **Many clients miss the same result** | 🟢 one query, the others wait; also across proxies | not described | not described | 🟢 shallow: [one query](https://readyset.io/docs/reference/config-options), the others wait |
| **An expired result is refreshed** | before it expires, popular ones first | by the first client after a [soft limit](https://proxysql.com/documentation/query-cache/) (off by default) | by the first client after a [soft limit](https://mariadb.com/docs/maxscale/reference/maxscale-filters/maxscale-cache/cache-settings) (off by default) | shallow: in the background, on access or by schedule |
| **Several proxies share results** | 🟢 yes, [cache nodes](../shared-cache.md) | 🔻 – | 🟢 yes, with [Redis](https://mariadb.com/docs/maxscale/reference/maxscale-filters/maxscale-cache/cache-storage); Memcached up to 25.10 | 🔻 – |
| **Full cache** | 🟢 keeps what saves the most time for its size | 🔻 "[no LRU-based eviction](https://proxysql.com/documentation/query-cache/)"; entries leave when they expire | older ones are removed | 🟢 shallow: weighs cost against use |
| **Limit for memory** | 🟢 of the process | 🔻 results; "not strictly enforced" | results; for each thread, or for all | 80% of the machine by default |
| **Cache size for each tenant** | 🟢 [yes](../tenants.md): each server group and user, in local memory and in the shared cache | – ([one size](https://proxysql.com/documentation/query-cache/) for all) | a size for each [cache filter](https://mariadb.com/docs/maxscale/reference/maxscale-filters/maxscale-cache/cache-settings), so for each service | – ([one limit](https://readyset.io/docs/reference/config-options) for all) |
| **Work and load for each tenant** | 🟢 [yes](../tenants.md): cache work per second, queries, run time and connections, over all proxies | connections of each user; rules can delay the queries of a user | queries per second [of a session](https://mariadb.com/docs/maxscale/reference/maxscale-filters/maxscale-throttle-filter), not of a user | – |
| **Users** | 🟢 separate; shared in groups that you define | – | [shared by default](https://mariadb.com/docs/maxscale/reference/maxscale-filters/maxscale-cache/cache-settings); `users=isolated` separates | shallow: [shared](https://readyset.io/docs/concepts/shallow-caching); can [check rights](https://readyset.io/docs/reference/user-management) |
| **A session sees its own writes** | 🟢 always | – | with `invalidate=current` | optional, for a time after a write, or by [waiting](https://readyset.io/docs/concepts/read-your-writes) |
| **Prepared statements** | 🟢 cached | [experimental](https://proxysql.com/documentation/mysql-prepared-query-result-cache) since 3.1.12, not in 3.0 | 🔻 [not cached](https://mariadb.com/docs/maxscale/reference/maxscale-filters/maxscale-cache) | 🟢 cached |
| **Compressed results** | 🟢 LZ4, zstd, optional | – | – | – |
| **Passwords** | 🟢 none in the proxy; the database checks | [in its table of users](https://proxysql.com/documentation/password-management) | [reads accounts](https://mariadb.com/docs/maxscale/maxscale-security/authentication-modules) from the database | [its own list of users](https://readyset.io/docs/reference/user-management) |
| **Block or limit queries** | 🟢 yes, [by pattern](../query-rules.md), user, group | 🟢 rules can block, delay, and set a time limit | a [filter](https://mariadb.com/docs/maxscale/reference/maxscale-filters) slows down sessions with too many queries | 🔻 – |
| **Connections** | 🔻 one to the server for each client; reuse after logout optional | 🟢 [multiplexing](https://proxysql.com/documentation/multiplexing) | [pool](https://mariadb.com/docs/maxscale/reference/maxscale-servers), off by default | – |
| **Failover** | follows the new primary; does not promote | follows `read_only` of the servers | 🟢 follows, and [promotes](https://mariadb.com/docs/maxscale/maxscale-architecture/mariadb-maxscale-overview) | 🔻 deep: list of servers, followed by a new copy of all tables |
| **Read from replicas** | own port, with a limit for the lag | 🟢 rules, for each query | 🟢 yes, splits reads from writes in a session | 🔻 – |
| **Prometheus** | yes | yes | OpenTelemetry; nothing about the cache in the [list](https://mariadb.com/docs/maxscale/reference/maxscale-telemetry) | yes |
| **MCP server for AI** | 🟢 yes | [4.0](https://proxysql.com/documentation/genai/mcp_server), prerelease | – | – |
| **MySQL and MariaDB** | both, tested with MySQL 8.4 and 9.7, MariaDB 12.3 | both | made for MariaDB; MySQL 8.4 worked in our tests | [MySQL 8.0](https://readyset.io/docs/cache/install-rs) and later |
| **Maturity** | 🔻 experimental | 🟢 in production for many years | 🟢 in production for many years | in production |

## Performance

Measured on January 1, 2027, with FunCache 27.1.1 (a development build), ProxySQL 3.0.14, MaxScale 24.02.9 and ReadySet stable-261217 with shallow caches. [Hardware, system and versions](#environment), [what each test does](tests.md), and [how to repeat them](https://github.com/Percona-Lab/cache-bench).

> **ProxySQL has a known issue** that matters here: up to 3.0.14, 3.1.14 and 4.0.14 it counts the memory for bookkeeping 32 times, so a large cache is only partly used. It is [fixed in the source](https://github.com/sysown/proxysql/pull/6945), but in no release yet. We test released versions only.

### Speed

![Requests per second: 1 KB from the cache, 1 MB from the cache, not cached](mysql-speed.svg)

64 clients (16 for 1 MB) ask again as soon as they have the answer. Clients, proxy and the simulated database share 8 CPUs, so this is about the CPU time that each needs. [With one client and a real database](../latency.md), a hit takes 23 to 25 µs with FunCache, MaxScale and ProxySQL.

🟢 best, 🔻 worst in the row, where the difference is more than 10%. Move the mouse over the name of a test for what it does and why it matters, or [read about all of them](tests.md).

<!-- table speed -->
| Test | Measured | FunCache | ProxySQL | MaxScale | ReadySet |
|---|---|--:|--:|--:|--:|
| **[Small results](tests.md#small-results "64 clients read results of 1 KB that are all in the cache, each again as soon as it has the answer. It shows how much the proxy can answer before its processor is full.")** | requests per second | 🟢 132,000 | 🟢 133,000 | 🟢 127,000 | 🔻 54,000 |
|  | median | 0.45 ms | 🟢 0.4 ms | 🟢 0.41 ms | 🔻 1.2 ms |
|  | slowest 1% | 🟢 1.1 ms | 1.8 ms | 2.1 ms | 🔻 2.5 ms |
|  | processor time for each | 🟢 21 µs | 25 µs | 25 µs | 🔻 103 µs |
| **[Large results](tests.md#large-results "16 clients read results of 1 MB that are all in the cache, as fast as they can. Reports and lists are large, and copying them costs more than finding them.")** | requests per second | 🟢 8,890 | 5,540 | 5,700 | 🔻 4,560 |
|  | processor time for each | 🟢 345 µs | 866 µs | 477 µs | 🔻 1,140 µs |
| **[Not cached](tests.md#not-cached "64 clients send queries that nobody asked to cache. They pass through to a database that answers at once. Most queries of an application are not cached, and each of them pays for the way through the proxy.")** | requests per second | 🟢 45,200 | 40,100 | 🟢 43,500 | 🔻 25,200 |
|  | processor time for each | 🟢 38 µs | 65 µs | 45 µs | 🔻 161 µs |
<!-- end -->

**In short:** small results come from the cache about as fast with FunCache, ProxySQL and MaxScale; for large ones, and for queries that are not cached, FunCache needs the least CPU time. ReadySet's shallow caches need more in all three cases.

### Under stress

![Popular results lost, and failed requests after a restart and with a slow database](mysql-stress.svg)

🟢 best, 🔻 worst in the row, where the difference is more than 10%. Move the mouse over the name of a test for what it does and why it matters, or [read about all of them](tests.md).

<!-- table stress -->
| Test | Measured | FunCache | ProxySQL | MaxScale | ReadySet |
|---|---|--:|--:|--:|--:|
| **[Hot result expires](tests.md#hot-result-expires "2,000 requests per second ask for the same result. The query takes 0.1 s, and the result may live for 1 s, so it expires ten times. When a popular result ends, hundreds of clients can miss it at the same moment and all ask the database: a stampede.")** | queries sent to the database | 14 | 11 | 11 | 15 |
|  | slowest 1% of the clients | 🟢 0.31 ms | 🟢 0.32 ms | 🟢 0.31 ms | 🔻 9.8 ms |
| **[Many expire together](tests.md#many-expire-together "2,000 different results are stored at the same moment, and so they all expire at the same moment, every 3 s. 4,000 requests per second ask for them. This is what happens after a start, a flush or a batch job: the database is idle, and then gets everything at once.")** | most queries at once at the database | 🔻 204 | 🔻 206 | 🔻 223 | 🟢 140 |
|  | slowest 1% of the clients | 52 ms | 52 ms | 52 ms | 52 ms |
| **[Slow query, short life](tests.md#slow-query-short-life "A query takes 600 ms, and its result may be only 200 ms old. 500 requests per second ask for it, for 8 s. It happens when the database gets slower than anybody expected. If each client that asks meanwhile starts the same query again, a slow database gets thousands of queries instead of a dozen.")** | queries sent to the database | 🟢 14 | 🔻 1,670 | 🔻 1,730 | 🟢 10 |
| **[Result turns out uncacheable](tests.md#result-turns-out-uncacheable "100 clients ask for the same result at the same time, and wait for the one that runs the query. Then the result comes with a warning, and is not cached. Waiting for each other is good if there is something to share. If not, a proxy that lets them go one after the other makes the last one wait very long.")** | wait of the last client, in query times | 🔻 5.1× | 🟢 1.2× | 🟢 1× | 🟢 1.1× |
| **[One huge result](tests.md#one-huge-result "The cache is 70% full of popular results. Then one client reads a single result as large as the whole cache. One export or report should not throw out what everybody else uses.")** | popular results lost | 🟢 0% | 🟢 0% | 🟢 0% | 🔻 55% |
| **[Used only once](tests.md#used-only-once "The cache is 70% full of popular results. Then 1,000 queries per second come that are never repeated, with results of 16 KB, for 10 s. A search engine's robot, or a batch job that walks through a table, does this. A cache that always keeps the newest results loses the useful ones.")** | popular results lost | 🟢 9.8% | 42% | 🔻 49% | 44% |
| **[Restart](tests.md#restart "The proxy is stopped and started again under load, so its cache is empty. 2,000 requests per second go on, but the database can only run 400 of these queries per second. Systems that depend on their cache often do not recover from losing it: clients give up after a second and ask again, which makes even more load.")** | time to recover | 🟢 3.8 s | 🔻 over 20 s | 🔻 over 20 s | 4.2 s |
|  | failed requests | 🟢 0.75% | 🔻 81% | 38% | 🟢 0.2% |
| **[Slow database](tests.md#slow-database "The database gets slow for 5 s: each query takes 510 ms instead of 10 ms. Then it is fast again. Results live for 2 s, and 1,000 requests per second go on all the time. A backup, a lock or a failing disk does this. A short problem must not become a long one because of all the queries that pile up.")** | failed requests | 🟢 0.48% | 🔻 94% | 🔻 91% | 🟢 0% |
<!-- end -->

**In short:**

- One popular result that expires is no problem for any of them, with a soft limit set for ProxySQL and MaxScale.
- FunCache and ReadySet run a query once when many clients miss its result. With ProxySQL and MaxScale each of them asks the database. That is why they send over 1,600 queries in *Slow query, short life*, and why the database did not get out of the overload before the end of *Restart* and
  *Slow database*. In *Restart* they also sent so much that the benchmark itself fell behind, so take their values there as a direction only.
- FunCache is the slowest in *Result turns out uncacheable*: it lets the others that waited run [a limited number at a time](../design.md), to protect the database.
- ProxySQL lost 36% of the popular results to one very large one in one of three runs, and none in the other two.

### Memory

![Memory of the process beside the configured limit](mysql-memory.svg)

🟢 best, 🔻 worst in the row, where the difference is more than 10%. Move the mouse over the name of a test for what it does and why it matters, or [read about all of them](tests.md).

<!-- table memory -->
| Test | Measured | FunCache | ProxySQL | MaxScale | ReadySet |
|---|---|--:|--:|--:|--:|
| **[Full cache, small results](tests.md#full-cache-small-results "The cache is filled with twice as many results of 200 bytes as fit. With small results, the memory for bookkeeping is larger than the data. Some products count it, and others take it on top of the limit that you set.")** | 64 MB: memory of the process | 🟢 76 MB | 117 MB | 163 MB | 🔻 182 MB |
|  | 64 MB: results in it | 🔻 55,900 | 🟢 94,800 | 🟢 95,500 | 🟢 93,100 |
|  | 1 GB: memory of the process | 🟢 1,030 MB | 224 MB | 1,630 MB | 🔻 2,360 MB |
|  | 1 GB: results in it | 897,000 | 🔻 204,000 | 🟢 1,520,000 | 🟢 1,540,000 |
| **[Mixed sizes](tests.md#mixed-sizes "Results of very different size replace each other in a full cache, until ten times the size of the cache has passed through. Memory gets fragmented this way, and a process can grow far over the limit in the course of days.")** | 64 MB: memory of the process | 🟢 81 MB | 🔻 444 MB | 96 MB | 125 MB |
|  | 1 GB: memory of the process | 🟢 1,060 MB | 🔻 619 MB | 1,230 MB | 1,380 MB |
| **[Most expire](tests.md#most-expire "The cache is full, then 95% of the results expire. Other programs on the machine could use this memory, if it is given back.")** | 64 MB: when full | 🟢 87 MB | 98 MB | 🟢 88 MB | 🔻 137 MB |
|  | 64 MB: 20 s later | 🟢 21 MB | 54 MB | 🔻 89 MB | 🔻 98 MB |
|  | 1 GB: when full | 🟢 1,150 MB | 🔻 459 MB | 🟢 1,210 MB | 1,530 MB |
|  | 1 GB: 20 s later | 🟢 91 MB | 190 MB | 🔻 1,220 MB | 484 MB |
| **[Connections](tests.md#connections "5,000 clients connect, each reads one result of 20 KB, and they stay connected. Applications keep many connections open that do nothing most of the time.")** | memory for each | 🟢 30 KB | 100 KB | 60 KB | 🔻 135 KB |
| **[Slow clients](tests.md#slow-clients "50 clients read a result of 20 MB each, at 5 MB per second. A proxy that first reads the whole result into memory needs 1 GB here, whatever the size of its cache.")** | not cached: memory added | 30 MB | 🔻 1,080 MB | 17 MB | 🟢 5.3 MB |
|  | to be cached: memory added | 228 MB | 🔻 1,290 MB | 🔻 1,330 MB | 🟢 6.3 MB |
| **[Many statements](tests.md#many-statements "50,000 statements that differ in more than their values, for example in the number of elements of a list. Generated SQL looks like this. What a proxy remembers about each statement can add up to more than the cache.")** | memory added | 61 MB | 🟢 0 MB | 18 MB | 🔻 1,690 MB |
| **[Light load](tests.md#light-load "50 requests per second for 3 MB of popular results, and now and then a large result. On a small server, the memory that a proxy needs anyway counts more than the cache.")** | memory of the process | 🟢 15 MB | 56 MB | 🔻 93 MB | 48 MB |
<!-- end -->

**In short:** FunCache counts the memory of the whole process, so it stays near the limit, and it gives memory back. For that it holds fewer small results than the others at the same setting: compare the lines of *Full cache, small results*. ReadySet hardly needs memory for slow clients, but much for statements that it has not seen before; it
got through only 10,400 of the 50,000 in the two minutes of that test. ProxySQL with 1 GB is the known issue above.

64 MB: three runs. 1 GB: two runs.


### Environment

Differences between machines are larger than most of those in the tables, so compare only within a table.

| | Speed, under stress | Memory |
|---|---|---|
| **Machine** | Akamai (Linode) `g6-dedicated-8` in us-southeast: a virtual machine (KVM) with 8 dedicated CPUs and 16 GB of memory | Akamai (Linode) `g7-highmem-8` in us-southeast: a virtual machine (KVM) with 8 CPUs and 150 GB of memory |
| **Processor** | AMD EPYC 7713, 8 virtual CPUs with one thread each, one NUMA node. The host and its caches are shared with other customers | the same |
| **System** | Ubuntu 26.04.1 LTS, Linux 7.0.0-48-generic, glibc 2.43 | the same |
| **Kernel settings** | as installed: transparent huge pages `madvise`, swappiness 60, 496 MB of swap | the same |
| **Also running** | MySQL, Docker and FoundationDB for development, not used by the tests | FoundationDB, not used by the tests |
| **When** | January 1, 2027, 11:33 to 12:06 UTC | January 1, 2027, 01:59 to 05:36 UTC |
| **FunCache** | development build of 27.1.1 | development build of December 31, 2026 |
| **cache-bench** | commit `51a7b63` | commit `6536e1b` |

The same for both:

| | |
|---|---|
| **Network** | everything on the one machine, over TCP on the loopback interface, without TLS. So there is no network delay, and clients, proxy and database share the 8 CPUs |
| **Database** | simulated by [cache-bench](https://github.com/Percona-Lab/cache-bench) in the same process as the clients; results are made in memory, and a query takes as long as the test says |
| **Disk** | not used by the tests |
| **Versions** | ProxySQL 3.0.14, MaxScale 24.02.9, ReadySet stable-261217 (`0af7b51`), each the package or program of its maker, installed without a container |

### Settings

Cache of 64 MB, or 1 GB where it says so. What differs from the defaults, apart from addresses, accounts, and the rule that chooses the queries:

| | |
|---|---|
| [FunCache](https://github.com/Percona-Lab/cache-bench/blob/main/targets/funcache.toml) | no TLS |
| [ProxySQL](https://github.com/Percona-Lab/cache-bench/blob/main/targets/proxysql.toml) | 8 threads, `query_cache_soft_ttl_pct=80`, `query_cache_stores_empty_result=true`, monitoring off, more connections allowed |
| [MaxScale](https://github.com/Percona-Lab/cache-bench/blob/main/targets/maxscale.toml) | 8 threads, `cached_data=shared`, `users=isolated`, `soft_ttl` at 80% |
| [ReadySet](https://github.com/Percona-Lab/cache-bench/blob/main/targets/readyset-shallow.toml) | `--cache-mode shallow`, caches created by a hint |
