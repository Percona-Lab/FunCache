# PostgreSQL: FunCache, Pgpool-II, ProxySQL, ReadySet, PgCache

[How these pages were made](index.md#how-to-read-these-pages). FunCache is ours, and experimental.

## Features

| | FunCache 27.1 | Pgpool-II 4.8 | ProxySQL 3.0, 3.1 | ReadySet (December 2026) | PgCache 0.9 |
|---|---|---|---|---|---|
| **[License](index.md#licenses)** | **Open source:** [Apache 2.0](https://github.com/Percona-Lab/FunCache/blob/main/LICENSE) | **Open source:** [permissive](https://github.com/pgpool/pgpool2/blob/master/COPYING), similar to BSD and MIT | **Open source:** [GPL 3](https://github.com/sysown/proxysql/blob/v3.1/LICENSE) | **Source available:** [BSL 1.1](https://github.com/readysettech/readyset/blob/main/LICENSE); free in production up to 2 GB of memory in total | **Source available:** [Elastic License 2.0](https://github.com/PgCache/pgcache/blob/main/LICENSE.txt); free, but not as a managed service for others |
| **What to cache** | comment in the query, pattern, user, table, setting of the session | [all SELECTs](https://www.pgpool.net/docs/latest/en/html/runtime-in-memory-query-cache.html) that are safe, lists of tables, comment | [rules](https://proxysql.com/documentation/query-cache/): user, database, pattern; comment (`cache_ttl`) | statement [`CREATE CACHE`](https://readyset.io/docs/command-reference), [hint](https://readyset.io/docs/concepts/shallow-caching/hint-based-caches) in the query, or all | [all that it can](https://www.pgcache.com/docs/how-caching-works/); lists of tables |
| **Results end** | after a time, or [when data changes](../postgresql.md#following-changes), from the log (logical replication) | after a time, and with writes [that pass through](https://www.pgpool.net/docs/latest/en/html/runtime-in-memory-query-cache.html) | after a time; "[writes do not invalidate](https://proxysql.com/documentation/query-cache/)" | *shallow* caches: after a time. *[Deep](https://readyset.io/docs/concepts/deep-caching)* caches: updated from the log, for the queries that they support | [when data changes](https://www.pgcache.com/docs/how-caching-works/), from the log; no time to live |
| **Queries by primary key** | end only when their rows change | end with any change of the table | – | deep: updated | updated |
| **Many clients miss the same result** | one query, the others wait; also across proxies | – | not described | shallow: [one query](https://readyset.io/docs/reference/config-options), the others wait | [one query](https://www.pgcache.com/docs/how-caching-works/), the others wait |
| **An expired result is refreshed** | before it expires, popular ones first | – | by the first client after a [soft limit](https://proxysql.com/documentation/query-cache/) (off by default) | shallow: in the background, on access or by schedule | nothing expires; chosen queries are loaded again after a change |
| **Several proxies share results** | yes, [cache nodes](../shared-cache.md) | with memcached as the store | – | – | [no](https://www.pgcache.com/docs/operations/) |
| **Full cache** | keeps what saves the most time for its size | the oldest block is used again | "[no LRU-based eviction](https://proxysql.com/documentation/query-cache/)"; entries leave when they expire | shallow: weighs cost against use | [clock or oldest first](https://www.pgcache.com/docs/configuration/) |
| **Users** | separate; shared in groups that you define | separate | – | shallow: [shared](https://readyset.io/docs/concepts/shallow-caching), except with row-level security | [by role and tenant](https://www.pgcache.com/) with row-level security |
| **A session sees its own writes** | always | writes end the results of the table | – | optional, for a time after a write, or by [waiting](https://readyset.io/docs/concepts/read-your-writes) | [always](https://www.pgcache.com/docs/how-caching-works/) |
| **Prepared statements** | cached | cached | [experimental](https://proxysql.com/documentation/pgsql-prepared-query-result-cache) since 3.1.12, not in 3.0 | cached | cached |
| **Passwords** | none in the proxy; the database checks | in its configuration or a file | in its table of users | [its own list of users](https://readyset.io/docs/reference/user-management) | [one](https://www.pgcache.com/docs/configuration/) for the database |
| **Block or limit queries** | yes, [by pattern](../query-rules.md), user, group | – | rules can block | – | – |
| **Connections** | one to the server for each client | reuse after logout | multiplexing | – | works with PgBouncer |
| **Failover** | follows the new primary; does not promote | follows, and promotes with a script of yours | follows | [one server](https://readyset.io/docs/reference/failover) | [one server](https://www.pgcache.com/docs/operations/) |
| **Read from replicas** | own port, with a limit for the lag | yes, splits reads from writes in a session | rules, for each query | – | – |
| **Versions of PostgreSQL** | tested with 14 and 18 | – | – | [13 and later](https://readyset.io/docs/cache/install-rs) | [16 to 18](https://www.pgcache.com/docs/compatibility/) |
| **Prometheus** | yes | own statements (`SHOW POOL_CACHE`) | yes | yes | [yes](https://www.pgcache.com/docs/monitoring/) |
| **Maturity** | experimental | in production for many years | in production for many years; PostgreSQL since 3.0 | in production | "[pre-1.0, and has not been battle-tested at scale](https://github.com/PgCache/pgcache)" |

## Performance

Measured on January 1, 2027, with FunCache 27.1.1 (a development build), Pgpool-II 4.8.0, ProxySQL 3.0.14 and ReadySet stable-261217 with shallow caches. PgCache is not included: it has no time to live and follows the changes of real tables, which the simulated database does not have.
[What the scenarios do, and how to repeat them](https://github.com/Percona-Lab/cache-bench).

> **ProxySQL has a known issue** that matters here: up to 3.0.14, 3.1.14 and 4.0.14 it counts the memory for bookkeeping 32 times, so a large cache is only partly used. It is [fixed in the source](https://github.com/sysown/proxysql/pull/6945), but in no release yet. We test released versions only.

### Speed and stress

Being measured with the same scenarios as [for MySQL](mysql.md#speed); the results come here next. [What each proxy adds to a query, and how fast a hit is](../latency.md), was measured for PostgreSQL, too: a hit takes 23 to 25 µs with FunCache, Pgpool-II and ProxySQL.

### Memory

![Memory of the process beside the configured limit](postgresql-memory.svg)

<!-- table memory -->
| | FunCache | ProxySQL | Pgpool-II | ReadySet |
|---|--:|--:|--:|--:|
| **Small results** (200 B), cache of 64 MB: the process takes | 76 MB | 103 MB | 190 MB | 172 MB |
| … and holds | 71,400 results | 96,000 results | 64,000 results | 51,000 results |
| … cache of 1 GB: the process takes | 1,040 MB | 209 MB | 1,210 MB | 2,200 MB |
| … and holds | 1,190,000 results | 225,000 results | 1,050,000 results | 793,000 results |
| **Results of very different size replace each other**, 64 MB | 83 MB | 423 MB | 201 MB | 146 MB |
| … 1 GB | 1,060 MB | 631 MB | 1,240 MB | 1,870 MB |
| **Most results expire**, 64 MB: full | 86 MB | 93 MB | 217 MB | 155 MB |
| … 20 s later | 25 MB | 40 MB | 217 MB | 101 MB |
| … 1 GB: full | 1,130 MB | 454 MB | 1,240 MB | 1,680 MB |
| … 20 s later | 91 MB | 102 MB | 1,240 MB | 596 MB |
| **5,000 connections**, each used once: for each | 33 KB | 97 KB | 117 KB | – |
| **50 slow clients read 20 MB each**, not cached: added | 33 MB | 997 MB | 218 MB | 11 MB |
| … cached, each its own | 121 MB | 1,200 MB | 92 MB | 113 MB |
| **50,000 different statements** on a full cache: added | 71 MB | 0.27 MB | 0.031 MB | 1,470 MB |
| **Light load** on a small server, 3 MB of popular results | 18 MB | 46 MB | 145 MB | 69 MB |
<!-- end -->

**In short:** FunCache counts the memory of the whole process, so it stays near the limit, and it gives memory back. Pgpool-II reserves its cache at the start and never grows for results, but runs a process per connection: with our settings these take about 130 MB before the first query, and that is in its numbers. ReadySet
needs much memory for statements that it has not seen before. ProxySQL with 1 GB is the known issue above.

Two values need an explanation. Pgpool-II did not cache the results of 20 MB, which are larger than its `memqcache_maxcache` in this test. With more entries per MB (`memqcache_max_num_cache`), it holds more small results: 110,000 instead of 64,000 in 64 MB. There is no value yet for ReadySet with 5,000 connections, because our test database allowed too few; this is being repeated.

64 MB: three runs. 1 GB: two runs.

### Settings

Cache of 64 MB, or 1 GB where it says so. What differs from the defaults, apart from addresses, accounts, and the rule that chooses the queries:

| | |
|---|---|
| [FunCache](https://github.com/Percona-Lab/cache-bench/blob/main/targets/postgresql/funcache.toml) | no TLS |
| [Pgpool-II](https://github.com/Percona-Lab/cache-bench/blob/main/targets/postgresql/pgpool.toml) | `backend_clustering_mode=raw`, 1,000 processes (6,000 for the test with 5,000 connections), started as needed, `max_pool=1`, `memqcache_auto_cache_invalidation=off`, as the other caches end results by time only; `memqcache_maxcache` and `memqcache_cache_block_size` of 1 MB; room for one result for each KB of cache |
| [ProxySQL](https://github.com/Percona-Lab/cache-bench/blob/main/targets/postgresql/proxysql.toml) | 8 threads, `query_cache_soft_ttl_pct=80`, `query_cache_stores_empty_result=true`, monitoring off, more connections allowed |
| [ReadySet](https://github.com/Percona-Lab/cache-bench/blob/main/targets/postgresql/readyset-shallow.toml) | `--cache-mode shallow`, caches created by a hint |
