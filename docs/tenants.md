# One caching tier for many tenants

Most caches belong to one application. FunCache is made to be shared: the applications, teams or customers of a company use one caching tier, for MySQL, MariaDB, PostgreSQL and MongoDB, and **each gets its own part of it**.

![Three tenants with different databases. Each application server has a FunCache with a local cache. All of them share a tier of cache nodes, in which every tenant has a limit. An AI assistant is connected through MCP](assets/shared-tier.svg)

- **A local cache next to each application** answers the queries where every microsecond counts, from memory on the same machine: about 0.02 ms, without a network.
- **A shared tier behind them** keeps the results of expensive queries. Each of those runs once for all servers of the tenant. Its memory is bought, watched and extended once, and not for every application.
- **Limits for each tenant** decide how much of both it can take, and how much load it can put on its database.

**Nothing to be installed on the application servers?** Then they connect to the shared tier directly, and its servers hold both caches. Each tenant can choose: [the two ways to deploy it](deployment.md).

Without the shared tier, all of this works too, on a single proxy.

## What is a tenant?

A [server group](server-groups.md#server-groups), which is an application with its own database, or a user of a shared database, or both. Groups of different protocols can use the same cache nodes.

Tenants do not get each other's results: the group and the user are part of the key. Rules, statistics and flushes are separate for each group, too. Users share results only if you put them in [a user group](../README.md#what-to-expect-from-cached-results).

## What can be limited

None of these is set by default. Usage is always counted, so you can look first.

| | Setting | What happens at the limit |
|---|---|---|
| **Cache size**, local | `local_size` | The tenant's own results make room. For a group, this memory is also *reserved*: others cannot take it |
| **Cache size**, shared tier | `shared_size` | No new results of this tenant are stored there until some expire. Its local caches go on |
| **Query volume**, cache | `request_units` per second | Queries wait. One unit is a small answer from local memory; large ones and those from the shared tier [cost more](server-groups.md#request-units). So a tenant with only cache hits is limited as well. Unused units are saved for peaks |
| **Query volume**, database | `database_queries` per second, `database_running` at the same time, `database_time` | Only queries that the cache cannot answer count. They wait for their turn, and fail after `database_wait` |
| **Runaway queries** | `database_timeout` | The database ends the query |
| **Connections** | `max_connections` | Further clients get the error that the database would give |
| **Everything** | `suspended` | The tenant is refused |

All but `local_size` count over all proxies together. [The details](server-groups.md#tenants-usage-and-limits), for example which statements never wait.

One bad query is the problem, and not a tenant? [Block it or limit it alone](query-rules.md).

## Example

```toml
[[group]]
name = "reports"
protocol = "postgresql"
listen = "/run/funcache/.s.PGSQL.5432"
[group.backend]
address = "reports-db:5432"

[group.quota]
shared_size = "2GB"              # in the shared tier
request_units = 5000             # work of the cache per second
database_running = 5             # queries at the database at the same time

[group.user_quota]               # every user of this group, each on its own
max_connections = 50
```

Limits can be changed while everything runs, for all proxies at once:

```sh
funcache usage --since 7d                                  # what does each tenant take?
funcache -g reports set quota --shared-size 4GB            # more room
funcache -g reports set quota --database-running 2 --database-trial true    # what would this limit do?
funcache -g reports suspend batch_user                     # stop one user now
```

An AI assistant does the same through the [MCP server](mcp.md): "Which tenant makes the most load, and what would be a sensible limit?" With the read-only token it can look and advise, but change nothing.

## What is not separated

- **The shared tier trusts the proxies.** Who can reach its FoundationDB can read all shared results. It suits the applications of one company, whose servers you control. Give customers the address of a proxy, never of FoundationDB or a cache node. For data that must be apart, use a cluster of its own.
- **`shared_size` is a limit, not a reservation.** If the limits add up to more than the nodes have and these are full, the results that save the least time leave first, whoever they belong to.
- **Processor and network of a cache node** are shared. `request_units` limits how much of them a tenant can use.
- **The limits protect from accidents and noisy neighbours**, not from somebody who wants to do harm.

Each FunCache runs next to its application, so the local caches of different applications are separate processes on separate machines anyway.
