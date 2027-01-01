# FunCache

**The AI-native, multi-tenant, multi-protocol caching tier.** One cache that all applications of a company can share, for MySQL, MariaDB, PostgreSQL and MongoDB. They connect to it as if it were the database. Queries that you choose are answered from memory; all others pass through.

![Three tenants with different databases. Each application server has a FunCache with a local cache. All of them share a tier of cache nodes, in which every tenant has a limit. An AI assistant is connected through MCP](assets/shared-tier.svg)

| | |
|---|---|
| **Multi-tenant** | teams, applications or customers share one tier, each with [limits of its own](tenants.md) for cache size, query volume, database load and connections |
| **Two tiers** | a local cache on each application server for the fastest answers, and [cache nodes](shared-cache.md) that share the results of expensive queries. Or [the shared tier only](deployment.md#central-proxies), with nothing installed on the application servers |
| **Multi-protocol** | the same program, rules, limits and cache nodes for MySQL, MariaDB, [PostgreSQL](postgresql.md) and [MongoDB](mongodb.md) |
| **AI-native** | a built-in [MCP server](mcp.md) and skills: an assistant finds what is worth caching, explains, and sets rules and limits |

> **Early and experimental.** It was designed, written and tested with an AI assistant and has only been spot-checked by a person. Do not put it in front of a production database yet.

```sh
mysql -h 127.0.0.1 -P 3307 -u app -p          # the same user, password and queries as before

funcache queries                              # what runs, and what it costs
funcache set query 2c0c9e3f7a514b7e --ttl 1m  # keep results of this pattern for a minute
```

## What it does

| | |
|---|---|
| **Choose what to cache** | by a comment in the query, by pattern, by user, or by table. No change to the application is needed |
| **Results end when data changes** | if you want: FunCache [follows the log](invalidation.md) of the database. Queries by primary key stay when other rows change |
| **No stampedes** | many clients that miss the same result cause one query. Popular results are refreshed before they expire |
| **No passwords in the proxy** | the database checks each login itself |
| **Bad queries under control** | block a pattern, limit how many run at once, give it less or more time: [rules for queries](query-rules.md) |
| **Failover and replicas** | [follows the primary](server-groups.md) and reads from replicas that are not too far behind |

## Start

- **Download** a program for Linux from the [releases](https://github.com/Percona-Lab/FunCache/releases), or build it: [Quick start](../README.md#quick-start)
- Your database: MySQL and MariaDB ([README](../README.md)), [PostgreSQL](postgresql.md), [MongoDB](mongodb.md)
- [Where to run it](deployment.md), [health checks, stopping, containers](running.md), and [how to watch it](monitoring.md)

## How does it compare?

With [ProxySQL, MaxScale and ReadySet for MySQL](compare/mysql.md), [Pgpool-II, ProxySQL, ReadySet and PgCache for PostgreSQL](compare/postgresql.md), and [BSONic for MongoDB](compare/mongodb.md): features, speed, memory, and what happens under stress.
A query that is not cached takes [about 0.03 ms longer](latency.md).
