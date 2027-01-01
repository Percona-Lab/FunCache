# FunCache

**A caching proxy for MySQL, MariaDB, PostgreSQL and MongoDB.** Applications connect to it as if it were the database. Queries that you choose are answered from memory; all others pass through.

> **Early and experimental.** It was designed, written and tested with an AI assistant and has only been spot-checked by a person. Do not put it in front of a production database yet.

```sh
mysql -h 127.0.0.1 -P 3307 -u app -p          # the same user, password and queries as before

funcache queries                              # what runs, and what it costs
funcache set query 2c0c9e3f7a514b7e --ttl 1m  # keep results of this pattern for a minute
```

| | |
|---|---|
| **Choose what to cache** | by a comment in the query, by pattern, by user, or by table. No change to the application is needed |
| **Results end when data changes** | if you want: FunCache [follows the log](invalidation.md) of the database. Queries by primary key stay when other rows change |
| **No stampedes** | many clients that miss the same result cause one query. Popular results are refreshed before they expire |
| **No passwords in the proxy** | the database checks each login itself |
| **Bad queries under control** | block a pattern, limit how many run at once, give it less or more time: [rules for queries](query-rules.md) |
| **One cache for many proxies** | [cache nodes](shared-cache.md) keep what the proxies share |
| **Failover and replicas** | [follows the primary](server-groups.md) and reads from replicas that are not too far behind |
| **Made for AI assistants, too** | with an [MCP server](mcp.md) and skills |

## Start

- **Download** a program for Linux from the [releases](https://github.com/Percona-Lab/FunCache/releases), or build it: [Quick start](../README.md#quick-start)
- Your database: MySQL and MariaDB ([README](../README.md)), [PostgreSQL](postgresql.md), [MongoDB](mongodb.md)
- [Where to run it](deployment.md), and [how to watch it](monitoring.md)

## How does it compare?

With [ProxySQL, MaxScale and ReadySet for MySQL](compare/mysql.md), [Pgpool-II, ProxySQL, ReadySet and PgCache for PostgreSQL](compare/postgresql.md), and [BSONic for MongoDB](compare/mongodb.md): features, speed, memory, and what happens under stress.
A query that is not cached takes [about 0.03 ms longer](latency.md).
