# FunCache beside other caching proxies

| Database | Compared |
|---|---|
| [MySQL and MariaDB](mysql.md) | ProxySQL, MaxScale, ReadySet |
| [PostgreSQL](postgresql.md) | Pgpool-II, ProxySQL, ReadySet, PgCache (features only) |
| [MongoDB](mongodb.md) | BSONic |

[What each proxy adds to a query that is not cached](../latency.md) has a page of its own, with poolers such as PgBouncer as well.

## Which one fits?

- **You need open source:** FunCache, ProxySQL, Pgpool-II or BSONic. [Licenses](#licenses)
- **You need a mature product now:** not FunCache, which is experimental. ProxySQL, MaxScale and Pgpool-II have been in production for many years.
- **You want results that end when data changes, whoever changes it:** FunCache for all three databases, ReadySet with deep caches for MySQL and PostgreSQL, PgCache for PostgreSQL. MaxScale and Pgpool-II see the writes that pass through them.
- **You want results to be updated, and not fetched again, when rows change:** ReadySet's deep caches for MySQL and PostgreSQL, or PgCache for PostgreSQL. The others, FunCache included, ask the database again.
- **You want one cache for many applications or customers, with a limit for each:** FunCache. We found no limits of the cache size for a user or an application in the documentation of the others; MaxScale has one for each of its services.
- **You also need to share connections among clients (multiplexing) or to split reads from writes within a session:** ProxySQL, or MaxScale. FunCache does neither.
- **You want to cache without touching the application, and results shared by several proxies:** FunCache, or MaxScale with Redis.

## Licenses

| | License | Open source | Free in production |
|---|---|---|---|
| **FunCache** | [Apache 2.0](https://github.com/Percona-Lab/FunCache/blob/main/LICENSE) | yes | yes |
| **ProxySQL** | [GPL 3](https://github.com/sysown/proxysql/blob/v3.1/LICENSE) | yes | yes |
| **Pgpool-II** | [its own](https://github.com/pgpool/pgpool2/blob/master/COPYING), permissive, similar to BSD and MIT | yes | yes |
| **BSONic** | [Apache 2.0](https://github.com/7erry/BSONic/blob/main/LICENSE) | yes | yes |
| **PgCache** | [Elastic License 2.0](https://github.com/PgCache/pgcache/blob/main/LICENSE.txt) | no, source available | yes, but not to offer it to others as a managed service |
| **ReadySet** | [Business Source License 1.1](https://github.com/readysettech/readyset/blob/main/LICENSE); each version becomes Apache 2.0 after four years | no, source available | up to 2 GB of memory over all instances, and not as a managed service |
| **MaxScale 24.02** | [Business Source License 1.1](https://github.com/mariadb-corporation/MaxScale/blob/24.02/LICENSE.TXT); becomes GPL 2 or later on April 10, 2027 | no, source available | with fewer than three server instances |
| **MaxScale, newer** | commercial. The [public repository](https://github.com/mariadb-corporation/MaxScale) ends with 24.02, is archived, and says that "the Open Source version of MaxScale is no longer supported or maintained"; we found no public source of later ones | no | since 26.10 it [needs a license key](https://mariadb.com/docs/maxscale/maxscale-management/deployment/installation-and-configuration/maxscale-license-key) to start, from a subscription or for a trial |

"Source available" means that you can read and change the source, but that the license limits what you may use it for, so it is not [open source](https://opensource.org/osd). This is our summary from January 1, 2027, and not legal advice: read the license itself before you decide.

## How to read these pages

- **FunCache is ours, so we are not neutral.** The comparison was made with an AI assistant and checked in part by hand. It may contain mistakes. If you know a product better, please [open an issue](https://github.com/Percona-Lab/FunCache/issues): we will correct it.
- **Features** are from the documentation of each product on January 1, 2027. "–" means that we did not find it there, not that it does not exist.
- **Performance** was measured with [cache-bench](https://github.com/Percona-Lab/cache-bench), a program of ours that plays both the clients and the database, so that it knows each query that reaches the database. Anybody can repeat it. All numbers are medians,
  of three runs unless it says otherwise, on virtual machines with 8 CPUs of an AMD EPYC 7713, which share their hardware with others. Each page has a section *Environment* with the hardware, the system and all versions. Differences of less than 10% mean nothing.
- **Settings:** each product gets the same size of cache and time to live, and what its documentation advises for this purpose. The files are [in the repository](https://github.com/Percona-Lab/cache-bench/tree/main/targets), and the pages list what differs from the defaults.
- **Only released versions** of the other products. FunCache was tested as a development build of 27.1.1 and, for memory, a version from the day before.
- **Not published:** the scenarios that check whether results are correct. These pages are about speed, load and memory.
