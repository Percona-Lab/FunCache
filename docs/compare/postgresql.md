# PostgreSQL: FunCache, Pgpool-II, ProxySQL, ReadySet, PgCache

[How these pages were made](index.md#how-to-read-these-pages). FunCache is ours, and experimental.

## Features

🟢 does most, 🔻 does least, in our judgement; unmarked where it is a matter of taste or the difference is small. "–": not found in the documentation.

| | FunCache 27.1 | Pgpool-II 4.8 | ProxySQL 3.0, 3.1 | ReadySet (December 2026) | PgCache 0.9 |
|---|---|---|---|---|---|
| **[License](index.md#licenses)** | 🟢 **Open source:** [Apache 2.0](https://github.com/Percona-Lab/FunCache/blob/main/LICENSE) | 🟢 **Open source:** [permissive](https://github.com/pgpool/pgpool2/blob/master/COPYING), similar to BSD and MIT | 🟢 **Open source:** [GPL 3](https://github.com/sysown/proxysql/blob/v3.1/LICENSE) | 🔻 **Source available:** [BSL 1.1](https://github.com/readysettech/readyset/blob/main/LICENSE); free in production up to 2 GB of memory in total | 🔻 **Source available:** [Elastic License 2.0](https://github.com/PgCache/pgcache/blob/main/LICENSE.txt); free, but not as a managed service for others |
| **What to cache** | comment in the query, pattern, user, table, setting of the session | [all SELECTs](https://www.pgpool.net/docs/latest/en/html/runtime-in-memory-query-cache.html) that are safe, lists of tables, comment | [rules](https://proxysql.com/documentation/query-cache/): user, database, pattern; comment (`cache_ttl`) | statement [`CREATE CACHE`](https://readyset.io/docs/command-reference), [hint](https://readyset.io/docs/concepts/shallow-caching/hint-based-caches) in the query, or all | [all that it can](https://www.pgcache.com/docs/how-caching-works/); lists of tables |
| **Results end** | 🟢 after a time, or [when data changes](../postgresql.md#following-changes), from the log (logical replication) | after a time, and with writes [that pass through](https://www.pgpool.net/docs/latest/en/html/runtime-in-memory-query-cache.html) | 🔻 after a time; "[writes do not invalidate](https://proxysql.com/documentation/query-cache/)" | 🟢 *shallow* caches: after a time. *[Deep](https://readyset.io/docs/concepts/deep-caching)* caches: updated from the log, for the queries that they support | 🟢 [when data changes](https://www.pgcache.com/docs/how-caching-works/), from the log; no time to live |
| **Queries by primary key** | 🟢 end only when their rows change | end with any change of the table | 🔻 – | 🟢 deep: updated | 🟢 updated |
| **Many clients miss the same result** | 🟢 one query, the others wait; also across proxies | 🔻 – | not described | 🟢 shallow: [one query](https://readyset.io/docs/reference/config-options), the others wait | 🟢 [one query](https://www.pgcache.com/docs/how-caching-works/), the others wait |
| **An expired result is refreshed** | 🟢 before it expires, popular ones first | 🔻 – | by the first client after a [soft limit](https://proxysql.com/documentation/query-cache/) (off by default) | 🟢 shallow: in the background, on access or by schedule | nothing expires; chosen queries are loaded again after a change |
| **Several proxies share results** | 🟢 yes, [cache nodes](../shared-cache.md) | 🟢 with memcached as the store | 🔻 – | 🔻 – | 🔻 [no](https://www.pgcache.com/docs/operations/) |
| **Full cache** | 🟢 keeps what saves the most time for its size | the oldest block is used again | 🔻 "[no LRU-based eviction](https://proxysql.com/documentation/query-cache/)"; entries leave when they expire | 🟢 shallow: weighs cost against use | [clock or oldest first](https://www.pgcache.com/docs/configuration/) |
| **Cache size for each tenant** | 🟢 [yes](../tenants.md): each server group and user, in local memory and in the shared cache | – ([one size](https://www.pgpool.net/docs/latest/en/html/runtime-in-memory-query-cache.html) for all) | – ([one size](https://proxysql.com/documentation/query-cache/) for all) | – ([one limit](https://readyset.io/docs/reference/config-options) for all) | – ([one limit](https://www.pgcache.com/docs/configuration/) for all) |
| **Work and load for each tenant** | 🟢 [yes](../tenants.md): cache work per second, queries, run time and connections, over all proxies | – | connections of each user | – | – |
| **Users** | 🟢 separate; shared in groups that you define | 🟢 separate | – | shallow: [shared](https://readyset.io/docs/concepts/shallow-caching), except with row-level security | 🟢 [by role and tenant](https://www.pgcache.com/) with row-level security |
| **A session sees its own writes** | 🟢 always | 🟢 writes end the results of the table | – | optional, for a time after a write, or by [waiting](https://readyset.io/docs/concepts/read-your-writes) | 🟢 [always](https://www.pgcache.com/docs/how-caching-works/) |
| **Prepared statements** | 🟢 cached | 🟢 cached | [experimental](https://proxysql.com/documentation/pgsql-prepared-query-result-cache) since 3.1.12, not in 3.0 | 🟢 cached | 🟢 cached |
| **Passwords** | 🟢 none in the proxy; the database checks | in its configuration or a file | in its table of users | [its own list of users](https://readyset.io/docs/reference/user-management) | [one](https://www.pgcache.com/docs/configuration/) for the database |
| **Block or limit queries** | 🟢 yes, [by pattern](../query-rules.md), user, group | 🔻 – | rules can block | 🔻 – | 🔻 – |
| **Connections** | 🔻 one to the server for each client | reuse after logout | 🟢 multiplexing | – | works with PgBouncer |
| **Failover** | follows the new primary; does not promote | 🟢 follows, and promotes with a script of yours | follows | 🔻 [one server](https://readyset.io/docs/reference/failover) | 🔻 [one server](https://www.pgcache.com/docs/operations/) |
| **Read from replicas** | own port, with a limit for the lag | 🟢 yes, splits reads from writes in a session | 🟢 rules, for each query | 🔻 – | 🔻 – |
| **Versions of PostgreSQL** | tested with 14 and 18 | – | – | [13 and later](https://readyset.io/docs/cache/install-rs) | [16 to 18](https://www.pgcache.com/docs/compatibility/) |
| **Prometheus** | yes | own statements (`SHOW POOL_CACHE`) | yes | yes | [yes](https://www.pgcache.com/docs/monitoring/) |
| **Maturity** | 🔻 experimental | 🟢 in production for many years | 🟢 in production for many years; PostgreSQL since 3.0 | in production | 🔻 "[pre-1.0, and has not been battle-tested at scale](https://github.com/PgCache/pgcache)" |

## Performance

Measured on January 1, 2027, with FunCache 27.1.1 (a development build), Pgpool-II 4.8.0, ProxySQL 3.0.14 and ReadySet stable-261217 with shallow caches. PgCache is not included: it has no time to live and follows the changes of real tables, which the simulated database does not have.
[Hardware, system and versions](#environment), [what each test does](tests.md), and [how to repeat them](https://github.com/Percona-Lab/cache-bench).

> **ProxySQL has a known issue** that matters here: up to 3.0.14, 3.1.14 and 4.0.14 it counts the memory for bookkeeping 32 times, so a large cache is only partly used. It is [fixed in the source](https://github.com/sysown/proxysql/pull/6945), but in no release yet. We test released versions only.

### Speed

![Requests per second: 1 KB from the cache, 1 MB from the cache, not cached](postgresql-speed.svg)

64 clients (16 for 1 MB) ask again as soon as they have the answer. Clients, proxy and the simulated database share 8 CPUs, so this is about the CPU time that each needs. [With one client and a real database](../latency.md), a hit takes 23 to 25 µs with FunCache, Pgpool-II and ProxySQL.

🟢 best, 🔻 worst in the row, where the difference is more than 10%. Move the mouse over the name of a test for what it does and why it matters, or [read about all of them](tests.md).

<!-- table speed -->
| Test | Measured | FunCache | ProxySQL | Pgpool-II | ReadySet |
|---|---|--:|--:|--:|--:|
| **[Small results](tests.md#small-results "64 clients read results of 1 KB that are all in the cache, each again as soon as it has the answer. It shows how much the proxy can answer before its processor is full.")** | requests per second | 93,000 | 🟢 110,000 | 🔻 36,000 | 45,500 |
|  | median | 0.65 ms | 🟢 0.5 ms | 🔻 1.8 ms | 1.4 ms |
|  | slowest 1% | 🟢 1.6 ms | 1.9 ms | 2.4 ms | 🔻 3.3 ms |
|  | processor time for each | 33 µs | 🟢 27 µs | 71 µs | 🔻 119 µs |
| **[Large results](tests.md#large-results "16 clients read results of 1 MB that are all in the cache, as fast as they can. Reports and lists are large, and copying them costs more than finding them.")** | requests per second | 🟢 8,020 | 4,590 | 🔻 2,280 | 4,790 |
|  | processor time for each | 🟢 396 µs | 812 µs | 🔻 2,010 µs | 995 µs |
| **[Not cached](tests.md#not-cached "64 clients send queries that nobody asked to cache. They pass through to a database that answers at once. Most queries of an application are not cached, and each of them pays for the way through the proxy.")** | requests per second | 🟢 32,400 | 🟢 31,400 | 27,000 | 🔻 20,800 |
|  | processor time for each | 🟢 55 µs | 71 µs | 111 µs | 🔻 181 µs |
<!-- end -->

**In short:** ProxySQL is the fastest with small results from the cache, and needs the least processor time for them; FunCache is second. For large results FunCache is ahead, and a query that is not cached costs it the least processor time. Pgpool-II runs a process for each client, which costs more when all processors are busy; [with one client](../latency.md) it is as fast as the others.

For Pgpool-II, two tests needed other settings than the rest. It caches every query unless told otherwise, so its cache is off in *Not cached*. In *Large results* it may store results of up to 2 MB, in blocks of 4 MB.

### Under stress

![Popular results lost, and failed requests after a restart and with a slow database](postgresql-stress.svg)

🟢 best, 🔻 worst in the row, where the difference is more than 10%. Move the mouse over the name of a test for what it does and why it matters, or [read about all of them](tests.md).

<!-- table stress -->
| Test | Measured | FunCache | ProxySQL | Pgpool-II | ReadySet |
|---|---|--:|--:|--:|--:|
| **[Hot result expires](tests.md#hot-result-expires "2,000 requests per second ask for the same result. The query takes 0.1 s, and the result may live for 1 s, so it expires ten times. When a popular result ends, hundreds of clients can miss it at the same moment and all ask the database: a stampede.")** | queries sent to the database | 🟢 14 | 🟢 11 | 🔻 1,030 | 🟢 15 |
|  | slowest 1% of the clients | 🟢 0.4 ms | 🟢 0.42 ms | 🔻 102 ms | 13 ms |
| **[Many expire together](tests.md#many-expire-together "2,000 different results are stored at the same moment, and so they all expire at the same moment, every 3 s. 4,000 requests per second ask for them. This is what happens after a start, a flush or a batch job: the database is idle, and then gets everything at once.")** | most queries at once at the database | 🟢 92 | 150 | 223 | 🔻 300 |
|  | slowest 1% of the clients | 🟢 52 ms | 🟢 52 ms | 🟢 52 ms | 🔻 76 ms |
| **[Slow query, short life](tests.md#slow-query-short-life "A query takes 600 ms, and its result may be only 200 ms old. 500 requests per second ask for it, for 8 s. It happens when the database gets slower than anybody expected. If each client that asks meanwhile starts the same query again, a slow database gets thousands of queries instead of a dozen.")** | queries sent to the database | 🟢 14 | 🔻 1,600 | 1,060 | 🟢 10 |
| **[Result turns out uncacheable](tests.md#result-turns-out-uncacheable "100 clients ask for the same result at the same time, and wait for the one that runs the query. Then the result comes with a warning, and is not cached. Waiting for each other is good if there is something to share. If not, a proxy that lets them go one after the other makes the last one wait very long.")** | wait of the last client, in query times | 🔻 5.1× | 🟢 1.2× | 🟢 1.2× | 🟢 1.1× |
| **[One huge result](tests.md#one-huge-result "The cache is 70% full of popular results. Then one client reads a single result as large as the whole cache. One export or report should not throw out what everybody else uses.")** | popular results lost | 🟢 0% | 🟢 0% | 🟢 0% | 🔻 64% |
| **[Used only once](tests.md#used-only-once "The cache is 70% full of popular results. Then 1,000 queries per second come that are never repeated, with results of 16 KB, for 10 s. A search engine's robot, or a batch job that walks through a table, does this. A cache that always keeps the newest results loses the useful ones.")** | popular results lost | 🟢 9.8% | 39% | 🔻 58% | 48% |
| **[Restart](tests.md#restart "The proxy is stopped and started again under load, so its cache is empty. 2,000 requests per second go on, but the database can only run 400 of these queries per second. Systems that depend on their cache often do not recover from losing it: clients give up after a second and ask again, which makes even more load.")** | time to recover | 🟢 3.8 s | 🔻 over 20 s | 4.7 s | 🔻 over 20 s |
|  | failed requests | 🟢 0.7% | 84% | 🟢 1.3% | 🔻 100% |
| **[Slow database](tests.md#slow-database "The database gets slow for 5 s: each query takes 510 ms instead of 10 ms. Then it is fast again. Results live for 2 s, and 1,000 requests per second go on all the time. A backup, a lock or a failing disk does this. A short problem must not become a long one because of all the queries that pile up.")** | failed requests | 🟢 0.49% | 🔻 96% | 🔻 89% | 🔻 92% |
<!-- end -->

**In short:**

- **Many clients miss the same result:** FunCache and ReadySet run the query once. With Pgpool-II and ProxySQL each client asks the database, and a *soft* time to live protects ProxySQL only in *Hot result expires*. Pgpool-II has none, so each time the hot result expires, about 100 clients run the query.
- **Restart:** FunCache and Pgpool-II recover within 5 s. With ProxySQL the database did not get out of the overload in the 20 s of the test, and the benchmark itself fell behind, so take its value as a direction only.
- **ReadySet after a restart:** all clients have to connect again, and that takes ReadySet long with PostgreSQL. We repeated it with a real PostgreSQL: right after the start, 20 new connections per second were no problem; with 200 per second they took about 1 s each, and with 500 per second no client that waits for 1 s got an answer. Clients that wait longer, or connect more slowly, will see it recover. With MySQL it recovered in 4 s. The failed requests in *Slow database* probably have the same reason, since clients that gave up connect again there, too; we did not check that.
- **FunCache is the slowest in *Result turns out uncacheable***: it lets the others that waited run [a limited number at a time](../design.md), to protect the database.
- **Slow database:** only FunCache gets through it. With the other three, about nine of ten requests fail from the start of the problem to the end of the test, 10 s after the database is fast again. With ProxySQL and Pgpool-II, hundreds or thousands of queries had piled up at the database by then; for ReadySet see above.

Pgpool-II ran *Many expire together* and *Slow database* on [a smaller machine with the same processor](#environment). On the machine of the other tests, but with up to 6,000 processes instead of 1,000, the results were nearly the same: 208 queries at once, 52 ms, and 89% failed.

### Memory

![Memory of the process beside the configured limit](postgresql-memory.svg)

🟢 best, 🔻 worst in the row, where the difference is more than 10%. Move the mouse over the name of a test for what it does and why it matters, or [read about all of them](tests.md).

<!-- table memory -->
| Test | Measured | FunCache | ProxySQL | Pgpool-II | ReadySet |
|---|---|--:|--:|--:|--:|
| **[Full cache, small results](tests.md#full-cache-small-results "The cache is filled with twice as many results of 200 bytes as fit. With small results, the memory for bookkeeping is larger than the data. Some products count it, and others take it on top of the limit that you set.")** | 64 MB: memory of the process | 🟢 76 MB | 103 MB | 🔻 190 MB | 🔻 172 MB |
|  | 64 MB: results in it | 71,400 | 🟢 96,000 | 64,000 | 🔻 51,000 |
|  | 1 GB: memory of the process | 🟢 1,040 MB | 209 MB | 1,210 MB | 🔻 2,200 MB |
|  | 1 GB: results in it | 🟢 1,190,000 | 🔻 225,000 | 1,050,000 | 793,000 |
| **[Mixed sizes](tests.md#mixed-sizes "Results of very different size replace each other in a full cache, until ten times the size of the cache has passed through. Memory gets fragmented this way, and a process can grow far over the limit in the course of days.")** | 64 MB: memory of the process | 🟢 83 MB | 🔻 423 MB | 201 MB | 146 MB |
|  | 1 GB: memory of the process | 🟢 1,060 MB | 631 MB | 1,240 MB | 🔻 1,870 MB |
| **[Most expire](tests.md#most-expire "The cache is full, then 95% of the results expire. Other programs on the machine could use this memory, if it is given back.")** | 64 MB: when full | 🟢 86 MB | 🟢 93 MB | 🔻 217 MB | 155 MB |
|  | 64 MB: 20 s later | 🟢 25 MB | 40 MB | 🔻 217 MB | 101 MB |
|  | 1 GB: when full | 🟢 1,130 MB | 454 MB | 🟢 1,240 MB | 🔻 1,680 MB |
|  | 1 GB: 20 s later | 🟢 91 MB | 102 MB | 🔻 1,240 MB | 596 MB |
| **[Connections](tests.md#connections "5,000 clients connect, each reads one result of 20 KB, and they stay connected. Applications keep many connections open that do nothing most of the time.")** | memory for each | 🟢 33 KB | 97 KB | 117 KB | 🔻 152 KB |
| **[Slow clients](tests.md#slow-clients "50 clients read a result of 20 MB each, at 5 MB per second. A proxy that first reads the whole result into memory needs 1 GB here, whatever the size of its cache.")** | not cached: memory added | 33 MB | 🔻 997 MB | 218 MB | 🟢 11 MB |
|  | to be cached: memory added | 121 MB | 🔻 1,200 MB | 🟢 92 MB | 113 MB |
| **[Many statements](tests.md#many-statements "50,000 statements that differ in more than their values, for example in the number of elements of a list. Generated SQL looks like this. What a proxy remembers about each statement can add up to more than the cache.")** | memory added | 71 MB | 🟢 0.27 MB | 🟢 0.031 MB | 🔻 1,470 MB |
| **[Light load](tests.md#light-load "50 requests per second for 3 MB of popular results, and now and then a large result. On a small server, the memory that a proxy needs anyway counts more than the cache.")** | memory of the process | 🟢 18 MB | 46 MB | 🔻 145 MB | 69 MB |
<!-- end -->

**In short:** FunCache counts the memory of the whole process, so it stays near the limit, and it gives memory back. Pgpool-II reserves its cache at the start and never grows for results, but runs a process per connection: with our settings these take about 130 MB before the first query, and that is in its numbers. ReadySet
needs much memory for statements that it has not seen before. ProxySQL with 1 GB is the known issue above.

Two values need an explanation. Pgpool-II did not cache the results of 20 MB, which are larger than its `memqcache_maxcache` in this test. With more entries per MB (`memqcache_max_num_cache`), it holds more small results: 110,000 instead of 64,000 in 64 MB.

64 MB: three runs. 1 GB: two runs.


### Environment

Differences between machines are larger than most of those in the tables, so compare only within a table.

| | |
|---|---|
| **Machine** | Akamai (Linode) `g7-highmem-8` in us-southeast: a virtual machine (KVM) with 8 CPUs and 150 GB of memory |
| **Processor** | AMD EPYC 7713, 8 virtual CPUs with one thread each, one NUMA node. The host and its caches are shared with other customers |
| **System** | Ubuntu 26.04.1 LTS, Linux 7.0.0-48-generic, glibc 2.43 |
| **Kernel settings** | as installed: transparent huge pages `madvise`, swappiness 60, 496 MB of swap |
| **Also running** | FoundationDB, not used by the tests, and a PostgreSQL 18.7 that answers what Pgpool-II and ReadySet ask the database about its tables and functions |
| **When** | January 1, 2027, 08:36 to 12:08 UTC (memory), 12:08 to 13:01 UTC (speed, under stress), and 13:11 to 13:35 UTC (five values that had to be repeated: Pgpool-II in *Not cached*, *Large results*, *Many expire together* and *Slow database*, ReadySet in *Connections*) |
| **Exception** | Pgpool-II in *Many expire together* and *Slow database*: Linode `g6-dedicated-8` with 8 CPUs of the same model, 16 GB of memory, and the same Linux version |
| **Network** | everything on the one machine, over TCP on the loopback interface, without TLS. So there is no network delay, and clients, proxy and database share the 8 CPUs |
| **Database** | simulated by [cache-bench](https://github.com/Percona-Lab/cache-bench) in the same process as the clients; results are made in memory, and a query takes as long as the test says |
| **Disk** | not used by the tests |
| **Tested with** | [cache-bench](https://github.com/Percona-Lab/cache-bench) at commit `51a7b63`, release build |
| **Versions** | FunCache: development build of 27.1.1. Pgpool-II 4.8.0. ProxySQL 3.0.14 and ReadySet stable-261217 (`0af7b51`), each the package or program of its maker. All installed without a container |

### Settings

Cache of 64 MB, or 1 GB where it says so. What differs from the defaults, apart from addresses, accounts, and the rule that chooses the queries:

| | |
|---|---|
| [FunCache](https://github.com/Percona-Lab/cache-bench/blob/main/targets/postgresql/funcache.toml) | no TLS |
| [Pgpool-II](https://github.com/Percona-Lab/cache-bench/blob/main/targets/postgresql/pgpool.toml) | `backend_clustering_mode=raw`, 1,000 processes (6,000 for the test with 5,000 connections), started as needed, `max_pool=1`, `memqcache_auto_cache_invalidation=off`, as the other caches end results by time only; `memqcache_maxcache` and `memqcache_cache_block_size` of 1 MB; room for one result for each KB of cache. *Not cached*: `memory_cache_enabled=off`. *Large results*: `memqcache_maxcache=2000000`, `memqcache_cache_block_size=4194304` |
| [ProxySQL](https://github.com/Percona-Lab/cache-bench/blob/main/targets/postgresql/proxysql.toml) | 8 threads, `query_cache_soft_ttl_pct=80`, `query_cache_stores_empty_result=true`, monitoring off, more connections allowed |
| [ReadySet](https://github.com/Percona-Lab/cache-bench/blob/main/targets/postgresql/readyset-shallow.toml) | `--cache-mode shallow`, caches created by a hint |
