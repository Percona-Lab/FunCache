# FunCache beside other caching proxies

| Database | Compared |
|---|---|
| [MySQL and MariaDB](mysql.md) | ProxySQL, MaxScale, ReadySet |
| [PostgreSQL](postgresql.md) | Pgpool-II, ProxySQL, ReadySet, PgCache (features only) |
| [MongoDB](mongodb.md) | BSONic |

[What each proxy adds to a query that is not cached](../latency.md) has a page of its own, with poolers such as PgBouncer as well.

## Which one fits?

- **You need a mature product now:** not FunCache, which is experimental. ProxySQL, MaxScale and Pgpool-II have been in production for many years.
- **You want results that end when data changes, whoever changes it:** FunCache for all three databases, ReadySet with deep caches for MySQL and PostgreSQL, PgCache for PostgreSQL. MaxScale and Pgpool-II see the writes that pass through them.
- **You want results to be updated, and not fetched again, when rows change:** ReadySet's deep caches for MySQL and PostgreSQL, or PgCache for PostgreSQL. The others, FunCache included, ask the database again.
- **You also need to share connections among clients (multiplexing) or to split reads from writes within a session:** ProxySQL, or MaxScale. FunCache does neither.
- **You want to cache without touching the application, and results shared by several proxies:** FunCache, or MaxScale with Redis.

## How to read these pages

- **FunCache is ours, so we are not neutral.** The comparison was made with an AI assistant and checked in part by hand. It may contain mistakes. If you know a product better, please [open an issue](https://github.com/Percona-Lab/FunCache/issues): we will correct it.
- **Features** are from the documentation of each product on January 1, 2027. "–" means that we did not find it there, not that it does not exist.
- **Performance** was measured with [cache-bench](https://github.com/Percona-Lab/cache-bench), a program of ours that plays both the clients and the database, so that it knows each query that reaches the database. Anybody can repeat it. All numbers are medians,
  of three runs unless it says otherwise, on virtual machines with 8 CPUs of an AMD EPYC 7713, which share their hardware with others. Differences of less than 10% mean nothing.
- **Settings:** each product gets the same size of cache and time to live, and what its documentation advises for this purpose. The files are [in the repository](https://github.com/Percona-Lab/cache-bench/tree/main/targets), and the pages list what differs from the defaults.
- **Only released versions** of the other products. FunCache was tested as a development build of 27.1.1 and, for memory, a version from the day before.
- **Not published:** the scenarios that check whether results are correct. These pages are about speed, load and memory.
