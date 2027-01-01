# MySQL and MariaDB: FunCache, ProxySQL, MaxScale, ReadySet

[How these pages were made](index.md#how-to-read-these-pages). FunCache is ours, and experimental.

## Features

| | FunCache 27.1 | ProxySQL 3.0, 3.1 | MaxScale | ReadySet (December 2026) |
|---|---|---|---|---|
| **[License](index.md#licenses)** | **Open source:** [Apache 2.0](https://github.com/Percona-Lab/FunCache/blob/main/LICENSE) | **Open source:** [GPL 3](https://github.com/sysown/proxysql/blob/v3.1/LICENSE) | Up to 24.02 **source available:** [BSL 1.1](https://github.com/mariadb-corporation/MaxScale/blob/24.02/LICENSE.TXT); free in production with fewer than three servers. Newer ones **commercial**, [without public source](index.md#licenses) | **Source available:** [BSL 1.1](https://github.com/readysettech/readyset/blob/main/LICENSE); free in production up to 2 GB of memory in total |
| **What to cache** | comment in the query, pattern, user, table, setting of the session | [rules](https://proxysql.com/documentation/query-cache/): user, schema, pattern; comment (`cache_ttl`) | all SELECTs, or [rules](https://mariadb.com/docs/maxscale/reference/maxscale-filters/maxscale-cache/cache-rules) by table, column, query, user; variable of the session | statement [`CREATE CACHE`](https://readyset.io/docs/command-reference), [hint](https://readyset.io/docs/concepts/shallow-caching/hint-based-caches) in the query, or all |
| **Results end** | after a time, or [when data changes](../invalidation.md), from the binary log | after a time; "[writes do not invalidate](https://proxysql.com/documentation/query-cache/)" | after a time; optionally with writes [that pass through](https://mariadb.com/docs/maxscale/reference/maxscale-filters/maxscale-cache) | *shallow* caches: after a time. *[Deep](https://readyset.io/docs/concepts/deep-caching)* caches: updated from the binary log, for the queries that they support |
| **Queries by primary key** | end only when their rows change | – | end with any change of the table | deep: updated |
| **Many clients miss the same result** | one query, the others wait; also across proxies | not described | not described | shallow: [one query](https://readyset.io/docs/reference/config-options), the others wait |
| **An expired result is refreshed** | before it expires, popular ones first | by the first client after a [soft limit](https://proxysql.com/documentation/query-cache/) (off by default) | by the first client after a [soft limit](https://mariadb.com/docs/maxscale/reference/maxscale-filters/maxscale-cache/cache-settings) (off by default) | shallow: in the background, on access or by schedule |
| **Several proxies share results** | yes, [cache nodes](../shared-cache.md) | – | yes, with [Redis](https://mariadb.com/docs/maxscale/reference/maxscale-filters/maxscale-cache/cache-storage); Memcached up to 25.10 | – |
| **Full cache** | keeps what saves the most time for its size | "[no LRU-based eviction](https://proxysql.com/documentation/query-cache/)"; entries leave when they expire | older ones are removed | shallow: weighs cost against use |
| **Limit for memory** | of the process | results; "not strictly enforced" | results; for each thread, or for all | 80% of the machine by default |
| **Users** | separate; shared in groups that you define | – | [shared by default](https://mariadb.com/docs/maxscale/reference/maxscale-filters/maxscale-cache/cache-settings); `users=isolated` separates | shallow: [shared](https://readyset.io/docs/concepts/shallow-caching); can [check rights](https://readyset.io/docs/reference/user-management) |
| **A session sees its own writes** | always | – | with `invalidate=current` | optional, for a time after a write, or by [waiting](https://readyset.io/docs/concepts/read-your-writes) |
| **Prepared statements** | cached | [experimental](https://proxysql.com/documentation/mysql-prepared-query-result-cache) since 3.1.12, not in 3.0 | [not cached](https://mariadb.com/docs/maxscale/reference/maxscale-filters/maxscale-cache) | cached |
| **Compressed results** | LZ4, zstd, optional | – | – | – |
| **Passwords** | none in the proxy; the database checks | [in its table of users](https://proxysql.com/documentation/password-management) | [reads accounts](https://mariadb.com/docs/maxscale/maxscale-security/authentication-modules) from the database | [its own list of users](https://readyset.io/docs/reference/user-management) |
| **Block or limit queries** | yes, [by pattern](../query-rules.md), user, group | rules can block, delay, and set a time limit | a [filter](https://mariadb.com/docs/maxscale/reference/maxscale-filters) slows down sessions with too many queries | – |
| **Connections** | one to the server for each client; reuse after logout optional | [multiplexing](https://proxysql.com/documentation/multiplexing) | [pool](https://mariadb.com/docs/maxscale/reference/maxscale-servers), off by default | – |
| **Failover** | follows the new primary; does not promote | follows `read_only` of the servers | follows, and [promotes](https://mariadb.com/docs/maxscale/maxscale-architecture/mariadb-maxscale-overview) | deep: list of servers, followed by a new copy of all tables |
| **Read from replicas** | own port, with a limit for the lag | rules, for each query | yes, splits reads from writes in a session | – |
| **Prometheus** | yes | yes | OpenTelemetry; nothing about the cache in the [list](https://mariadb.com/docs/maxscale/reference/maxscale-telemetry) | yes |
| **MCP server for AI** | yes | [4.0](https://proxysql.com/documentation/genai/mcp_server), prerelease | – | – |
| **MySQL and MariaDB** | both, tested with MySQL 8.4 and 9.7, MariaDB 12.3 | both | made for MariaDB; MySQL 8.4 worked in our tests | [MySQL 8.0](https://readyset.io/docs/cache/install-rs) and later |
| **Maturity** | experimental | in production for many years | in production for many years | in production |

## Performance

Measured on January 1, 2027 (memory: December 31, 2026) with FunCache 27.1.1 (a development build), ProxySQL 3.0.14, MaxScale 24.02.9 and ReadySet stable-261217 with shallow caches. [What the scenarios do, and how to repeat them](https://github.com/Percona-Lab/cache-bench).

> **ProxySQL has a known issue** that matters here: up to 3.0.14, 3.1.14 and 4.0.14 it counts the memory for bookkeeping 32 times, so a large cache is only partly used. It is [fixed in the source](https://github.com/sysown/proxysql/pull/6945), but in no release yet. We test released versions only.

### Speed

![Requests per second: 1 KB from the cache, 1 MB from the cache, not cached](mysql-speed.svg)

64 clients (16 for 1 MB) ask again as soon as they have the answer. Clients, proxy and the simulated database share 8 CPUs, so this is about the CPU time that each needs. [With one client and a real database](../latency.md), a hit takes 23 to 25 µs with FunCache, MaxScale and ProxySQL.

<!-- table speed -->
| | FunCache | ProxySQL | MaxScale | ReadySet |
|---|--:|--:|--:|--:|
| 1 KB from the cache: requests per second | 132,000 | 133,000 | 127,000 | 54,000 |
| … median | 0.45 ms | 0.4 ms | 0.41 ms | 1.2 ms |
| … slowest 1% | 1.1 ms | 1.8 ms | 2.1 ms | 2.5 ms |
| … CPU time of the proxy for each | 21 µs | 25 µs | 25 µs | 103 µs |
| 1 MB from the cache: requests per second | 8,890 | 5,540 | 5,700 | 4,560 |
| … CPU time of the proxy for each | 345 µs | 866 µs | 477 µs | 1,140 µs |
| 1 KB, not cached: requests per second | 45,200 | 40,100 | 43,500 | 25,200 |
| … CPU time of the proxy for each | 38 µs | 65 µs | 45 µs | 161 µs |
<!-- end -->

**In short:** small results come from the cache about as fast with FunCache, ProxySQL and MaxScale; for large ones, and for queries that are not cached, FunCache needs the least CPU time. ReadySet's shallow caches need more in all three cases.

### Under stress

![Popular results lost, and requests given up after a restart and after a slow database](mysql-stress.svg)

<!-- table stress -->
| | FunCache | ProxySQL | MaxScale | ReadySet |
|---|--:|--:|--:|--:|
| **A popular result expires** every second: queries at the database (10 needed) | 14 | 11 | 11 | 15 |
| … slowest 1% of the clients | 0.31 ms | 0.32 ms | 0.31 ms | 9.8 ms |
| **2,000 results expire together**: most queries at once at the database | 204 | 206 | 223 | 140 |
| … slowest 1% | 52 ms | 52 ms | 52 ms | 52 ms |
| **A query takes longer than its result may live**: queries at the database (about 13 needed) | 14 | 1,670 | 1,730 | 10 |
| **100 clients wait for a result that cannot be cached**: the last one waits, in times of the query | 5.1× | 1.2× | 1× | 1.1× |
| **One result as large as the whole cache**: popular results lost | 0% | 0% | 0% | 55% |
| **Many results used only once**: popular results lost | 9.8% | 42% | 49% | 44% |
| **Restart with an empty cache**, slow database: time until all is well again | 3,800 ms | not within 20 s | not within 20 s | 4,200 ms |
| … requests given up after three tries | 0.75% | 81% | 38% | 0.2% |
| **Database slow for 5 s**: requests given up after it | 0.48% | 94% | 91% | 0% |
<!-- end -->

**In short:**

- One popular result that expires is no problem for any of them, with a soft limit set for ProxySQL and MaxScale.
- FunCache and ReadySet run a query once when many clients miss its result. With ProxySQL and MaxScale each of them asks the database, and that decides the last three tests: the database in them runs 16 queries at a time, and clients give up after 1 s and try again, up to three times. So with these two it did not
  get out of the overload before the test ended. In the restart test they also sent so much that the benchmark itself fell behind, so take their values there as a direction only.
- FunCache is the slowest when a result turns out not to be cacheable, for a warning for example: the others that waited then run [a limited number at a time](../design.md), to protect the database. After three such results in a row, clients of that pattern no longer wait for each other.
- ProxySQL lost 36% of the popular results to one very large one in one of three runs, and none in the other two.

### Memory

![Memory of the process beside the configured limit](mysql-memory.svg)

<!-- table memory -->
| | FunCache | ProxySQL | MaxScale | ReadySet |
|---|--:|--:|--:|--:|
| **Small results** (200 B), cache of 64 MB: the process takes | 76 MB | 117 MB | 163 MB | 182 MB |
| … and holds | 55,900 results | 94,800 results | 95,500 results | 93,100 results |
| … cache of 1 GB: the process takes | 1,030 MB | 224 MB | 1,630 MB | 2,360 MB |
| … and holds | 897,000 results | 204,000 results | 1,520,000 results | 1,540,000 results |
| **Results of very different size replace each other**, 64 MB | 81 MB | 444 MB | 96 MB | 125 MB |
| … 1 GB | 1,060 MB | 619 MB | 1,230 MB | 1,380 MB |
| **Most results expire**, 64 MB: full | 87 MB | 98 MB | 88 MB | 137 MB |
| … 20 s later | 21 MB | 54 MB | 89 MB | 98 MB |
| … 1 GB: full | 1,150 MB | 459 MB | 1,210 MB | 1,530 MB |
| … 20 s later | 91 MB | 190 MB | 1,220 MB | 484 MB |
| **5,000 connections**, each used once: for each | 30 KB | 100 KB | 60 KB | 135 KB |
| **50 slow clients read 20 MB each**, not cached: added | 30 MB | 1,080 MB | 17 MB | 5.3 MB |
| … cached, each its own | 228 MB | 1,290 MB | 1,330 MB | 6.3 MB |
| **50,000 different statements** on a full cache: added | 61 MB | 0 MB | 18 MB | 1,690 MB |
| **Light load** on a small server, 3 MB of popular results | 15 MB | 56 MB | 93 MB | 48 MB |
<!-- end -->

**In short:** FunCache counts the memory of the whole process, so it stays near the limit, and it gives memory back. For that it holds fewer small results than the others at the same setting: compare the two lines. ReadySet hardly needs memory for slow clients, but much for statements that it has not seen before; it
got through only 10,400 of the 50,000 in the two minutes of that test. ProxySQL with 1 GB is the known issue above.

64 MB: three runs. 1 GB: two runs.

### Settings

Cache of 64 MB, or 1 GB where it says so. What differs from the defaults, apart from addresses, accounts, and the rule that chooses the queries:

| | |
|---|---|
| [FunCache](https://github.com/Percona-Lab/cache-bench/blob/main/targets/funcache.toml) | no TLS |
| [ProxySQL](https://github.com/Percona-Lab/cache-bench/blob/main/targets/proxysql.toml) | 8 threads, `query_cache_soft_ttl_pct=80`, `query_cache_stores_empty_result=true`, monitoring off, more connections allowed |
| [MaxScale](https://github.com/Percona-Lab/cache-bench/blob/main/targets/maxscale.toml) | 8 threads, `cached_data=shared`, `users=isolated`, `soft_ttl` at 80% |
| [ReadySet](https://github.com/Percona-Lab/cache-bench/blob/main/targets/readyset-shallow.toml) | `--cache-mode shallow`, caches created by a hint |
