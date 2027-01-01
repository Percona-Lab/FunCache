# What FunCache adds to a query it does not answer

A query that is not in the cache takes the way through FunCache for nothing. **On the same machine and through Unix sockets, that costs about 0.03 ms per query**, with MySQL as with PostgreSQL.
That is in the range of the fastest proxies and poolers, and less than half of the slowest ones. A query from the cache takes 0.023 ms, less than half the time the database needs for the simplest query.

Measured on 2026-12-31, one connection, a query for one row by primary key. [Hardware, system and versions](#how-it-was-measured). The number after + is what the proxy adds to the time of the database itself. 🟢 is the best and 🔻 the worst of a column, where the whole time differs by more than 10%.

| MySQL 8.4 | Not cached | Miss, then stored | From the cache |
|---|---|---|---|
| without a proxy | 55 µs | | |
| **FunCache** | 🟢 **80 µs (+25)** | 🟢 **87 µs (+32)** | **23 µs** |
| FunCache with a [shared cache](shared-cache.md)* | 🟢 83 µs (+27) | 🟢 88 µs (+32) | 23 µs |
| MaxScale 24.02 | 🟢 78 µs (+23) | 🟢 87 µs (+32) | 23 µs |
| ProxySQL 3.0 | 🔻 112 µs (+57) | 🔻 117 µs (+62) | 25 µs |

\* From a second run with a cache node, in which FunCache alone took 81, 87 and 23 µs. A query as fast as this one [does not ask the cache node](design.md#when-the-shared-cache-is-asked).

| PostgreSQL 18 | Not cached | Miss, then stored | From the cache |
|---|---|---|---|
| without a proxy | 72 µs | | |
| pgagroal 1.6 | 🟢 93 µs (+21) | no cache | |
| PgBouncer 1.25 | 🟢 96 µs (+24) | no cache | |
| PgDoorman | 🟢 101 µs (+29) | no cache | |
| **FunCache** | **103 µs (+31)** | 🟢 **118 µs (+46)** | **23 µs** |
| Pgpool-II 4.7 | 123 µs (+52) | 🟢 126 µs (+55) | 25 µs |
| ProxySQL 3.0 | 136 µs (+65) | 🔻 143 µs (+71) | 25 µs |
| Odyssey | 🔻 160 µs (+88) | no cache | |
| *over TCP on the same machine:* | | | |
| without a proxy | 86 µs | | |
| FunCache | 134 µs (+48) | 147 µs (+61) | 37 µs |
| PgDog | 135 µs (+49) | no cache | |
| PgCat | 178 µs (+92) | no cache | |

**Is that much?** It depends on what the query takes now. If the database is on another machine, the network alone usually takes several times as long, 0.2 to 1 ms. For the fastest queries to a database on the same machine it is an
addition of about 40%, and FunCache pays for itself there if roughly half of these queries come from the cache: a hit saves 32 µs with MySQL (49 with PostgreSQL), a miss costs 32 (46). Queries that are
not worth it can be left out with a rule; they still go through FunCache and cost the first column.

`funcache report` shows for a real application how many came from the cache and what a miss takes.

## Larger results

100 rows, 20 KB, one connection:

| | MySQL: not cached | miss, then stored | cached | PostgreSQL: not cached | miss, then stored | cached |
|---|---|---|---|---|---|---|
| without a proxy | 110 µs | | | 139 µs | | |
| **FunCache** | 🟢 **139 (+29)** | 🟢 **154 (+44)** | 🟢 **27** | 🟢 **168 (+29)** | 🟢 **189 (+51)** | 🟢 **31** |
| MaxScale | 🟢 141 (+31) | 173 (+62) | 🟢 28 | | | |
| ProxySQL | 🔻 216 (+105) | 🔻 222 (+112) | 🔻 32 | 🔻 243 (+104) | 🔻 256 (+117) | 🟢 32 |
| PgBouncer | | | | 🟢 165 (+27) | | |
| pgagroal | | | | 🟢 167 (+28) | | |
| PgDoorman | | | | 🟢 178 (+40) | | |
| Odyssey | | | | 🔻 232 (+93) | | |
| Pgpool-II | | | | 🔻 246 (+108) | 🔻 238 (+100) | 🔻 44 |

## Under full load

16 connections that send the next query at once, one row. Clients, proxy and database share the 8 CPUs, and these are all busy, so this shows how much CPU time a proxy takes from the others rather than what it adds in normal operation:

| MySQL | Not cached | Miss, then stored | From the cache |
|---|---|---|---|
| without a proxy | 157 µs, 97,000/s | | |
| **FunCache** | 🟢 **298 µs, 49,000/s** | 🟢 **328 µs, 46,000/s** | **70 µs, 215,000/s** |
| MaxScale | 🟢 272 µs, 54,000/s | 🟢 307 µs, 48,000/s | 🟢 62 µs, 238,000/s |
| ProxySQL | 🔻 320 µs, 45,000/s | 🔻 345 µs, 43,000/s | 🔻 129 µs, 135,000/s |

| PostgreSQL | Not cached | Miss, then stored | From the cache |
|---|---|---|---|
| without a proxy | 194 µs, 78,000/s | | |
| pgagroal | 🟢 247 µs, 62,000/s | | |
| PgDoorman | 339 µs, 43,000/s | | |
| **FunCache** | **345 µs, 43,000/s** | 🟢 **369 µs, 41,000/s** | 🟢 **83 µs, 184,000/s** |
| PgBouncer | 345 µs, 43,000/s | | |
| ProxySQL | 346 µs, 43,000/s | 🟢 350 µs, 41,000/s | 108 µs, 149,000/s |
| Odyssey | 518 µs, 29,000/s | | |
| Pgpool-II | 🔻 879 µs, 16,000/s | 🔻 872 µs, 17,000/s | 🔻 174 µs, 89,000/s |
| FunCache over TCP | 425 µs, 35,000/s | 467 µs, 32,000/s | 117 µs, 132,000/s |
| PgDog over TCP | 405 µs, 37,000/s | | |
| PgCat over TCP | 430 µs, 35,000/s | | |

## The slowest 1%

99% of the queries were faster than this (one connection, one row, not cached; miss, then stored):

| MySQL | | | PostgreSQL | | |
|---|---|---|---|---|---|
| without a proxy | 96 µs | | without a proxy | 118 µs | |
| FunCache | 156 µs | 241 µs | FunCache | 174 µs | 326 µs |
| MaxScale | 149 µs | 210 µs | PgBouncer | 178 µs | |
| ProxySQL | 199 µs | 188 µs | Odyssey | 246 µs | |
| | | | pgagroal | 273 µs | |
| | | | PgDoorman | 286 µs | |
| | | | ProxySQL | 305 µs | 218 µs |
| | | | Pgpool-II | 324 µs | 330 µs |

These values vary more from run to run than the medians.

## New connections

An application that connects for every request, as PHP often does, pays this as well. Connect, log in, `select 1`, close:

| MySQL | | PostgreSQL | |
|---|---|---|---|
| without a proxy | 0.48 ms | without a proxy | 6.3 ms |
| **FunCache** | **0.75 ms (+0.27)** | **FunCache** | **6.6 ms (+0.3)** |
| MaxScale | 0.71 ms (+0.23) | Odyssey | 6.9 ms (+0.6) |
| ProxySQL | 0.38 ms (−0.09) | pgagroal | 7.1 ms (+0.8) |
| | | Pgpool-II | 9.3 ms (+3.1) |
| | | PgDoorman, ProxySQL, PgBouncer | 3.5 to 3.7 ms (−2.6 to −2.8) |
| | | over TCP: without a proxy | 6.5 ms |
| | | over TCP: FunCache, PgDog, PgCat | 7.1, 4.5, 0.7 ms |

The ones that are faster than the database check the password themselves and reuse a connection to the server that is open already. By default FunCache logs in to the database for each client, so that privileges, passwords and session settings
are exactly those of the client. For MySQL, connections can be reused with `[pool]`; that was not measured here. Persistent connections in the application avoid this cost with every proxy.

## How it was measured

- **Machine:** Akamai (Linode) `g6-dedicated-8` in us-southeast: a virtual machine (KVM) with 8 dedicated CPUs and 16 GB of memory. AMD EPYC 7713, 8 virtual CPUs with one thread each, one NUMA node. The host and its caches are shared with other customers. Client, proxy and database on it.
- **System:** Ubuntu 26.04.1 LTS, Linux 7.0.0-48-generic, glibc 2.43; kernel settings as installed: transparent huge pages `madvise`, swappiness 60, 496 MB of swap.
- **Databases:** MySQL 8.4.13 and PostgreSQL 18.7 in containers (Docker 29.1.3).
- Unix sockets from the client to the proxy and from there to the database, except where the tables say TCP. PgDog and PgCat do not listen on a Unix socket.
- The client is a loop in C that sends a query and reads the answer, so it takes little time itself. Text protocol (PostgreSQL: simple query protocol), a new value in each query, 10,000 small rows that are all in the memory of the database.
- 0.7 s per case after a warm-up of 0.1 s, all proxies in turn, three rounds, the median of these. The rounds were mostly within 10%, those of ProxySQL and PgCat up to a factor of 2 apart.
- 4 threads for FunCache, ProxySQL, MaxScale, Odyssey, PgDoorman, PgDog and PgCat. PgBouncer has one thread; pgagroal and Pgpool-II use a process per connection.
- Poolers in transaction mode with up to 40 server connections; pgagroal with its default, one per client connection. PostgreSQL logins with SCRAM everywhere but at pgagroal's own door, which takes over the login of the server. ProxySQL with a cache rule for these queries, MaxScale with its cache filter, Pgpool-II with `memory_cache_enabled`; logging of
  connections off. Exact settings: [tests/latency](../tests/latency). Versions of the Docker images: latest on that day.
- Licenses: PgBouncer ISC; pgagroal and Odyssey BSD; PgDoorman and PgCat MIT; PgDog AGPL 3. All of these are open source. Those of the caching proxies, which are not all open source, are [here](compare/index.md#licenses).
- Left out: SPQR (its image needs a login), Supavisor and Multigres (built as a service or cluster of their own, not to run beside an application).

A virtual machine shares its hardware with others, so compare the numbers within a table, not with those of other pages. Repeat it on your machine; everything it needs is started and removed again:

```sh
sudo tests/latency/mysql.py target/release/funcache
sudo tests/latency/postgresql.py target/release/funcache
```

This page and the test were made with AI and checked in part by hand. They may contain mistakes; corrections are welcome.
