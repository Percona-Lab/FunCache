# Design

## What we took from other proxies

From their documentation, December 2026, when we started. "?" means the documentation does not say. A newer and longer comparison, with measurements: [FunCache beside other caching proxies](compare/index.md).

| | ProxySQL | MaxScale 24.02 | ReadySet (shallow) | FunCache |
|---|---|---|---|---|
| Choose by | query rules, comment | rules on table, column, query, user | cache per query, hint, automatic | comment, query, user, table age |
| Shared between proxies | no built-in option documented | Redis, Memcached | ? | its own cache nodes |
| Many clients, one miss | ? | only at soft TTL | yes | yes, also across proxies |
| Refresh before expiry | next client triggers it | next client triggers it | on a hit, or on a schedule | by the proxy, if the result is popular |
| Prepared statements | yes, recent versions | no | ? | yes |
| Private results per user | ? | optional | no | default, groups can share |
| Passwords | stored in the proxy | see note | stored in the proxy | not stored |

Note: how MaxScale learns about users was not on the pages we read.

Ideas adopted: query patterns with statistics and comments (ProxySQL), storage shared by proxies and
"cache until the first write of a transaction" (MaxScale), coalescing and finding candidates among live queries
(ReadySet).

## Cache comments

We found no standard for asking for caching in a comment (December 2026). Every product has its own form:

| Product | Example |
|---|---|
| ProxySQL | `/*+ ;cache_ttl=5000 */` (ms) |
| ReadySet | `/*rs+ CREATE SHALLOW CACHE POLICY TTL 300 SECONDS */` |
| pgpool-II | `/*FORCE QUERY CACHE*/`, `/*NO QUERY CACHE*/` |
| PHP mysqlnd_qc | `/*qc=on*//*qc_ttl=10*/` |
| HeliosProxy | `/* helios:cache_ttl=60 */` |
| AWS JDBC wrapper | `/* CACHE_PARAM(ttl=300s) */` |
| Go sqlcache, slonik | `@cache-ttl` in a comment |
| Teiid | `/*+ cache(ttl:n) */` |

MaxScale (24.02) has no cache comment. Its comments, such as `-- maxscale route to master`, only steer routing. Caching is
controlled by rules in a file and per session by variables: `SET @maxscale.cache.populate=true, @maxscale.cache.soft_ttl=30`.
FunCache does not follow these variables, but took over the idea: `SET @sqlcache = 'ttl=30s'`, with the words of the comment. In PostgreSQL it is the setting `sqlcache.hint`, so
that `SET LOCAL`, a rollback and the options of a connection string behave as for any other setting.

FunCache uses `/* sqlcache: ttl=30s */`: a neutral name, explicit units, and an ordinary comment rather than `/*+ */`, which
MySQL parses as an optimizer hint. `/*+ sqlcache: ttl=30s */` is accepted too, because clients that strip comments keep that
form, and so is the ProxySQL form, to ease moving. After `SELECT`, MySQL 8.4 answers both with warning 1064 "Optimizer hint
syntax error", which the client would see after every query. The proxy therefore cuts these two out of the text it sends, also
when it prepares or refreshes a statement. An ordinary comment is sent unchanged.

## Life of a query

1. `sql.rs` scans the text once: pattern id, tables, reasons not to cache, cache comment. Table names and reasons
   are the same for all queries of a pattern and are computed only the first time.
2. `policy.rs` decides: how long, and because of which rule.
3. The key is a BLAKE3 hash of the cluster name, user or group, database, character set, session settings, protocol
   flags that change the response, the text without comments, and the parameters of a prepared statement.
4. Local tier. A hit is the server's original response, sent as it is. Only the transaction flags are adapted.
5. On a miss, one session becomes the leader for that key and the others wait.
6. The leader asks the cache node to which the key belongs, [if that is worth the time](#when-the-shared-cache-is-asked). If the result is there, done.
   If another proxy holds the lease (the right to run the query), it waits for that proxy. Otherwise the answer is the lease.
7. The leader runs the query on its own server connection. Rows go to its client as they arrive and are
   collected at the same time. A slow client does not hold up the others. Large results that are being collected take at most a quarter of `local_size` together.
8. The result goes to the waiting clients and the local tier, then in the background to the cache node, which also
   ends the lease and passes the result to other proxies that wait.

Every new result that is shared goes to its node at once, not only when it proves popular or leaves local memory. Other proxies that
wait for the same result get it this way, and it survives a restart of the proxy. The price is sending every
result, wasted for queries that never repeat. `funcache report` shows how much was stored and how often something was found.

If the result cannot be shared (too large, or with [warnings](#warnings) that may be different next time), the waiting clients run the query themselves, at most
`max_same_query` at a time, so that waiting does not turn into a stampede. A client counts until its answer begins, so those that read slowly hold up nobody. After three such results in a row for a query
pattern, clients no longer wait for each other but start at once, within the same limit, until a result of that pattern
can be stored again.

If the leader fails, one of the waiting clients takes over. If a whole proxy fails, its leases end with its connections, or after 3 s of silence. A proxy that
only stood still and finishes later does not replace a newer result with its older one. SQL
errors are given to all waiting clients, but not stored.

## Warnings

MySQL and MariaDB can add warnings to a result, such as `Truncated incorrect INTEGER value: '12x'`, and a client can ask for them with `SHOW WARNINGS`. Such a result is cached, and its
warnings with it:

* After a query with warnings, FunCache asks the server what they are, on the same connection. Only a result that is going to be stored costs this, about 0.15 ms for one warning.
* If they only depend on the data, the query and the settings of the session, the result is stored: values that do not fit, division by zero, a shortened `GROUP_CONCAT`, deprecated syntax, hints for the optimizer without effect. They would be the same next time.
* With any other warning, the result is not stored, since it may not be complete. `LIMIT ROWS EXAMINED` of MariaDB ends a query early and only says so in a warning. The same if there are more warnings than the server lists (`max_error_count`: 1,024 in MySQL, 64 in MariaDB).
* After a hit, `SHOW WARNINGS` is answered from memory. For other questions about the last statement, such as `@@warning_count`, `SHOW ERRORS` or `GET DIAGNOSTICS`, and if the list is not in memory, the server runs the query again first, so that its answer is right.
* After a hit without warnings, the server first forgets those of an older statement.

An application that depends on warnings which change from one run to the next, although the query and the data are the same, needs `with_warnings = false` in `[cache]`. Then no result with warnings
is cached. Or do not cache just that query.

## When the shared cache is asked

[Cache nodes](shared-cache.md) keep the results that proxies share. A lookup there is a trip over the network. A database on the same machine
answers simple queries faster than that. So FunCache compares, for each pattern of queries, what it has measured lately:

- **How long the query runs**, including the way to the database.
- **How long a lookup takes** in this proxy. Without traffic to learn from, it measures one every few seconds.
- **How often a lookup finds something.** With a single proxy that is rare: what has expired locally has expired there too.

A pattern uses the shared cache if the time saved per lookup, `run time × part found`, is more than `shared.share_gain` (2) times the time
of a lookup. All others stay local: neither asked nor stored. If the database gets slow, more patterns
qualify by themselves.

- **To notice when a pattern is found more often**, one in `shared.share_sample` (64) of its results is shared all the same, the same ones in all
  proxies. Not for queries that are faster than a lookup, where it could not help.
- **Very slow queries are always shared**: FunCache assumes that at least 1% is found (`shared.share_min_found`), so with the defaults this
  is the case from 200 times the time of a lookup.
- **A pattern that has not run yet** is asked for.
- `shared.share = "always"` asks for every result. Choose it if the shared cache should take work off the database rather than save time, or
  should fill the local caches again after a restart. Each query that is not in the local cache then takes one round trip to the node longer.

The same query runs only once **within a proxy**, always; that is a look into a table in memory. **Between proxies** it runs once if it uses the shared cache: the lookup that finds nothing also brings
the right to run the query, so this costs no further trip. Two proxies that do not ask can both run it.

`funcache explain` tells for a query what applies now and the times behind it, `funcache report` how often the shared cache was left out.

## When in doubt, do not cache

The scanner is not a full parser. When it cannot tell which tables are used, or what a statement does to the
session, the query goes to the server. Session settings are followed by reading `SET` statements. A value
the proxy cannot know, such as `SET sql_mode = @old`, turns caching off for that session.

A result read inside a transaction may come from an old snapshot, so it is never stored for others.

## Prefetching

Every stored result gets a refresh time: 10% of the TTL before expiry, earlier for slow queries, at most half the TTL.
At that time the proxy refreshes it if it was used at least `min_hits` times. A miss costs one query per TTL as well,
so refreshing popular results adds little load. A result nobody uses is not refreshed again.

If more refreshes are due than may run at once, they wait in a queue. First comes the one with the highest *requests per second × run time*: so many
clients would be waiting if the result were missing, and so much waiting does each second of database time save. A refresh that does not get its turn in time
is dropped, and the next client runs the query.

How many run at once follows the database, between 4 and `concurrency` (32). There is no way to know beforehand what a database can do, so FunCache compares each refresh with
the run before of the same query. If queries take longer whenever more of them run, the database is busy, and more at once would only make everybody
wait: the number goes down by 30%. Otherwise it goes up by about one per round, but only while others are waiting. This does not need to know how fast the database is when it
has little to do. As a second sign, refreshes that take twice as long as the best run of the same query lately lower the number as well. That one also works if other proxies cause the load.

Measured with MySQL 8.4 and 160 clients, against the version before, which ran up to 8 refreshes at once in the order in which they were due. Averages of the time that clients waited:

| | Before | Now |
|---|---|---|
| 500 results of 100 ms each, a TTL of 2 s, a database with room for more | 8.2 ms; 10% of requests waited | 1.2 ms; 1.3% waited |
| Database with two CPU threads, almost fully used: 12 queries of 60 ms | 0.3 to 18 ms, 9 runs | 0.2 to 1.4 ms, 4 runs |
| The same runs: 900 queries of 3 ms | 0.3 to 0.9 ms | 0.6 to 3.0 ms |
| Database with much more to do than it can, from the clients alone | 272 to 367 ms, 4 runs | 314 to 333 ms, 2 runs |

So the expensive queries gain, the cheap ones lose a little when the database is full, and nothing helps a database that is too small. The same database with 32
at once and without this control: 39 ms for the expensive queries.

## Server groups and roles of servers

A group is one `App`: servers, rules, sessions, statistics. `Common` holds what all groups in a process share. Every result
belongs to a group through its key, and counts itself in and out of the group's memory.

`topology.rs` asks each server about itself and decides in one function without side effects, `decide()`, that is tested
with made-up servers. Rules we settled on:

- The primary must say so itself (writable, not replicating). Nobody is promoted for lack of another.
- A change needs evidence: another server replicates from the new primary, or it was a replica before. Otherwise a
  former primary with old data could take over as soon as the current one is out of sight.
- Sessions move by ending. Moving them silently would lose their state, or need the clients' passwords.

### Limits of users

Every session belongs to a server group and to a user in it, and both count what it does. A user with a limit of local memory has a list of its results in the local tier, oldest first. When it is over the limit, results are taken
from the front; one that was used since the last look goes to the end once more. A separate cache for every user would need
memory set aside for each, which does not work with thousands of accounts.

If groups share a port, the proxy greets the client before it knows the user. It offers only what the servers of all groups on the port can do,
and picks the group and the server when it reads the login packet. The password is not needed for that: the server asks for it as always.

A cache node knows for every result whose it is, and keeps a sum per user in each group.

### Request units

This follows [FunDB](https://github.com/Percona-Lab/FunDB)'s request units, but counts what the cache does. We had first limited the time that queries
take on the database. That is wrong for a cache: once a popular result is stored, it costs no database time at all, and can still take all of
a proxy.

The weights (`Work` in `limiter.rs`) are the processor time of the proxy, measured with results of 100 bytes to 1 MB:

| µs per query | 100 B | 10 KB | 100 KB | 1 MB |
|---|---|---|---|---|
| answered from local memory | 29 | 33 | 55 | 325 |
| answered from the shared cache* | 190 | 217 | 465 | 1,700 |
| passed on | 69 | 77 | 155 | 600 |
| not in the cache, stored locally | 82 | 112 | 300 | 1,350 |
| the same, and stored in the shared cache* | 520 | 587 | 855 | 3,450 |

\* Measured when results were still kept in FoundationDB, and not again with cache nodes.

One key per tenant has two buckets. The savings fill with what the tenant earns, and hold
what it earns in `burst_seconds`. The other one fills with the burst rate and holds one second of it. Proxies take from both
at once, up to what can be used in 200 ms, and before it is needed. So a busy tenant costs about five small transactions per second
in each proxy, not one per query. When nothing is left, each proxy asks again after 25 ms at the earliest: with more, the transactions of the proxies
get in each other's way.

A query takes the price of an answer from memory when it starts, and the difference is settled at the end. Those who have to wait stand in line, in order of
arrival.

### Sizes in the shared cache

The proxies ask each node about once per second how much a group and its users have there, add this up, and add what they
store themselves until then. Without that, a limit of 5 MB ended at 15 MB when 3 MB of new results arrived per second.

Usage by hour is kept in FoundationDB with atomic additions, so proxies never conflict there.

## Following changes

See [invalidation](invalidation.md) for what users need to know. `binlog.rs` reads the log, `invalidate.rs` keeps what changed.

- The order is what matters: a result takes the current number of changes *before* its query starts, and a change gets its number only *after* it is visible.
  So a result can be thrown away without need, but not be kept wrongly.
- Results from a replica take the number that belongs to what the replica had applied, judged from its lag and the times of recent numbers.
- Only the last number per table is kept, not every change. An unknown number, after a gap, counts as a change of everything.
- **Rows.** For tables with a primary key, the reader also announces a hash of the key of each changed row (`table` + `\x02` + hash + the columns of the key), at most 250 in one batch; more make it the whole table. A proxy remembers the last 10,000 per table. `keys.rs` finds the values that a query asks for,
  only when its table has changed, and compares hashes. The query side needs no catalog, because the announcement names the columns. Values that the database could compare in more than one way (collations, numbers as strings) are either made the same or not used. A row event must be used up exactly by what we know of its columns, otherwise it counts for the table.
- Waiting for visibility exists because the servers write the log before they commit in the storage engine. We tested MariaDB's snapshot position with
  transactions, DDL, MyISAM, Aria, XA and rotation.
- A statement in the log that is not understood, such as DDL of an unknown kind, counts as a change of everything.

**Writes through the proxy** (`writes = true`) use the same numbers without a log. When a client's statement may write, its tables are noted, and stamped when the server has finished and before the client
gets the answer. So whoever knows that the write is done gets no older result from this proxy. In a transaction the stamp comes with the commit. If the connection is lost in between, nobody knows whether the server did it, and the tables are stamped too.
The other proxies get the tables through FoundationDB, several writes in one step when there are many.

## What leaves when memory is full

`cache/room.rs`, for local memory and cache nodes alike. The usual order, what was used least recently or least often leaves first, counts hits. But a result that took 2 s to compute is worth more than one that took 0.2 ms.
So each result has a value: how often it was used × what a miss would cost ÷ its size, plus the level at which the last ones left. The lowest value leaves first, and since the level rises, a result that nobody asks for any more gets there in the end, however
expensive it was. How often a result was used is remembered for a while after it had to leave. This is known as GreedyDual-Size with frequency. The idea to look at the cost comes from ReadySet. There is nothing to set.

The cost is the time that the database took. In local memory, if the shared cache is worth asking, it is the time of a lookup there, plus that of the database as often as the result is not found.

Simulated in a unit test (`saves_more_time_than_the_usual_order`), with some results asked for much more than others and room for a part of them. Database time that is left, of what it would be without a cache; less is better:

| | Order before (the library `quick_cache`, looks at uses only) | Now |
|---|---|---|
| Costs differ widely between queries | 34% | **20%** |
| Costs differ, and half of the requests are for something asked only once | 69% | **64%** |
| All cost the same | 38% | 39% |
| All cost the same, half asked only once | 73% | 76% |

These are simulations, not measurements of an application. The share of queries answered from the cache can fall a little while the time saved rises, 62% to 58% in the first of them. That is intended.
When a full cache changes a lot it is slower: 8 to 9 million operations per second, one in ten of them a new result, instead of 9 to 15, on 8 cores (measured with the first version of it, which had other lists). Both are far more than a proxy handles.

## Memory

`memory.rs`. `cache.local_size` is a limit for memory that the system has to give, not only for the sum of the results. A process needs more than its data: pages that are partly free (fragmentation), statistics, buffers.

- **Once per second the process is measured.** What it uses besides the results is overhead, and is taken from the space for results. So fragmentation means that fewer results fit, not that the machine has less memory.
  The smallest overhead of the last 10 s counts, so that a few large responses on their way do not empty the cache. At least a quarter of the space stays for results.
- **On top of it** come the program itself (what it uses at the start and 8 MB, together about 15 MB) and 14 KB for each client connection. With large responses that are not cached, their buffers for the time of the transfer.
- **Results move together.** When many small results have left, those that stay are spread over pages that are partly free, and none of these can be given back. If this space is more than 5% of the cache, the results in pages with
  more than 1/8 free are copied to others, and the empty pages go back. Results are never changed, so a copy is enough. One that is being sent stays where it is. 64 results at a time, then others get their turn. If it helps little, it is tried less often.
- **Free memory** goes back to the system after about a second, and is used again until then. The allocator is jemalloc, since that of glibc keeps such memory without a limit.
- **Statistics of query patterns** use at most 1/16 of `cache.local_size`, between 2 and 64 MB. Those not seen for the longest time leave first.
- **Cache nodes** do the same with `node.size`.
- **With `memory.limit`** ([what it does](running.md#memory-in-a-container)) it looks 50 times per second when more than half of it is in use. This is not enough by itself: 2,000 queries at the same moment can bring 300 MB within half a second, a third of it in buffers of the system, which grow to several MB for each connection. So these get a limit, too, and at 92% queries wait for others to finish.

Measured with `cache.local_size = "64MB"`, 24 clients for 50 s on 8 CPUs, one run each. Memory of the process, median during the load and one second after it:

| | glibc, no such limit | Now |
|---|---|---|
| Results of 10 bytes to 4 MB, short TTL, few in the cache at a time | 125 MB, 132 MB | 73 MB, 28 MB |
| Results of 10 bytes to 3 MB, cache full | 140 MB, 156 MB | 77 MB, 54 MB |
| No caching, thousands of different query patterns | 49 MB, 53 MB | 22 MB, 20 MB |
| Small results only | 33 MB, 34 MB | 32 MB, 33 MB |

Part of it is buffers for results of several MB for 24 clients at once. Answers are as fast as with glibc: within 2%, small and with 1 MB, cached and not (median of 5 runs, 8 clients).

### What a result takes

With small results, most of the memory is not data but what comes with it, so this is kept small:

- One piece of memory for the text of the query and the response, and one of 160 bytes for the rest, such as times and counters.
- What is the same for many results is there once: the state of the session, the names of the tables, hints and rules. Also if each result comes from another connection.
- The lists (which one leaves next, which one to refresh when, how often those were used that had to leave) hold short numbers and no copies of the 16-byte key. About 120 bytes for each result in a full cache.

Bytes in use for each result, with the data (response and text of the query, 100 to 250 bytes here). 200,000 different queries over 8 connections, one run each:

| | Before | Now |
|---|---|---|
| Query without tables | 950 | 389 |
| Join of two tables | 1,130 | 515 |
| One table, a new connection for every 10 queries | 1,105 | 491 |

A full cache with `local_size = "64MB"`, after 500,000 different small queries without tables: 158,000 results instead of 48,000, and the process uses 76 MB instead of 78 MB. A hit takes no more CPU than before, a new result 2 to 4% less.

400,000 results of 50 to 950 bytes, 80% of which expire after 20 s: the process used 291 MB for the remaining 77 MB before results moved together, and 120 MB with it. The time for a hit did not change meanwhile (99.9% within 0.3 ms).

`funcache_memory_bytes` shows the memory of the process, what is in use, and the overhead.

## Compressed results

`pack.rs`. With `cache.compress = "auto"`, results are kept in local memory compressed as soon as memory is short, so that more of them fit.
Each result is compressed as a whole, columns and all rows together, not row by row: most of what can be saved is what rows have in common.

`cache.compress_method` is `lz4`, the faster one, or `zstd`, which saves more. The shared cache uses LZ4 in any case.

Each use of a compressed result has to decompress it, so there are exceptions:

- Results that are used often, more than `compress_max_hits` times per second, stay as they are. A compressed result that gets popular is put back uncompressed.
- Every query pattern remembers how well its results compressed. If they saved less than `compress_min_saving`, only one of `compress_retry` results is tried again, since data changes.
- Results below `compress_min_size` have little to gain, as each takes about 280 bytes of memory besides its data.

`always` compresses whatever gets smaller, at any time. The default is `off`.

Measured with 20,000 different queries for a list of order lines, 1 to 1,000 rows and 5 kB on average, some popular and most not. 4 clients without pauses, on an 8-CPU virtual machine;
one run of 5 s each after 5 s of filling the cache, so small differences mean nothing:

| `compress` | `compress_method` | Memory | Not in the cache | CPU of the proxy per query | Median response time |
|---|---|---|---|---|---|
| `off` | | 32 MB, too little | 20.1% | 65 µs | 0.13 ms |
| `auto` | `lz4` | 32 MB | 17.9% | 71 µs | 0.13 ms |
| `always` | `lz4` | 32 MB | 16.3% | 76 µs | 0.14 ms |
| `auto` | `zstd` | 32 MB | 15.6% | 74 µs | 0.13 ms |
| `always` | `zstd` | 32 MB | 12.2% | 81 µs | 0.14 ms |
| `off` | | 512 MB, enough | (still filling) | 52 µs | 0.11 ms |
| `always` | `lz4` | 512 MB | | 57 µs | 0.12 ms |
| `always` | `zstd` | 512 MB | | 70 µs | 0.13 ms |

LZ4 made these results about a quarter smaller and zstd at level 1 about half. Decompressing one took 5 µs with LZ4 and 16 µs with zstd. Texts and repeated values compress better, random identifiers and hashes hardly.
So if memory is short and queries take milliseconds on the database, `zstd` is worth its CPU time. If there is enough memory, leave compression off.
The report, `funcache status` and the metrics show how much is saved.

## FoundationDB

It holds what all proxies must agree on, but no results. Everything of a server group is below `prefix/name/`. Rules, flush times, the list of proxies, their statistics, connections, saved request units and usage records live under `s/`; a version key is watched, so changes
reach all proxies at once. `s/i/` has the changes of tables, the position in the binary log and the lease of the proxy that reads it. The list of cache nodes, for all groups, is below `prefix//m/`.

Until December 2026 the results were there too. They moved to [cache nodes](shared-cache.md) because a cache does not need what FoundationDB is good at, and paid for it: a lookup took two trips, a lock had to reach the disk,
FoundationDB does not evict, and a cluster without copies stopped completely when one server was lost.

If FoundationDB does not answer within `fdb.timeout`, the proxy continues with what it knows and checks in the
background until it is back. Proxies that start during an outage pass everything on, because they cannot know the rules.

Times are compared between proxies, so their clocks must be synchronized. A difference shifts the age of shared
results by the same amount.

## Limits of the database

`dbload.rs`. A query asks for its turn right before it goes to the server, so hits never do. A leader keeps the flight while it waits: whoever wants the same result waits for one turn, not for many.
This has a price if several users share results: a user without a limit can wait behind one that has reached its own.

- Time and number per second are budgets like request units, with the average run time of the pattern taken in advance and corrected at the end.
- The proxies divide `database_running` by demand (running and waiting), each calculating the same from what all have announced. Asking FoundationDB before every query would be exact but slower.
- `database_timeout` uses the settings of the server and not `KILL`, which would need another connection and privilege. The client's own value is kept in the user variable
  `@funcache_own_limit`, so that setting ours and saving it is one round trip.
- Lock waits cannot be told apart from work. Processor time by user, from the Performance Schema, would be fairer than run time and has not been tried.

## Statistics

Counters are kept in 16 sets, and a thread always uses the same one, so that threads do not wait for each other's memory.
Reading adds them up. Per query pattern there is one set. The rest is described in [monitoring](monitoring.md); some details:

- A refreshed result counts itself as used or unused when it is dropped, however that happens.
- Results evicted while still valid leave a mark in a small table of one word per slot. The next lookup of the same key
  finds it. Newer marks overwrite older ones.
- Candidates: for a sample of the keys, the proxy keeps for four TTLs when a cache would have stored the result, and
  a hash of it.

What we took from others: cache hits next to database runs for each query (ProxySQL), separate numbers for each tier
(MaxScale), refreshes by whether the result had changed or was used (ReadySet), eviction apart from expiry and reasons for
not caching (Varnish). None of those we looked at shows the database time saved.

## PostgreSQL

What works and the plan are in [postgresql.md](postgresql.md).
