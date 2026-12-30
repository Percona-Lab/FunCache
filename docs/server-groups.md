# Several servers, replicas and server groups

- [One primary with replicas](#one-primary-with-replicas): FunCache finds out which server is the primary and follows it.
- [Reading from replicas](#reading-from-replicas): a second port whose sessions go to replicas.
- [Users as tenants](#users-as-tenants): usage and quotas for every user of a shared server.
- [Server groups](#server-groups): one proxy, or a set of proxies with a common cache, for many databases, with quotas and
  usage per group.

## One primary with replicas

```toml
[backend]
address = ["db1:3306", "db2:3306"]     # one is enough if the others can be found

[monitor]
user = "funcache_mon"
password = "..."
```

FunCache looks at every server once per second (`monitor.interval`) and works out the roles from what the servers say:

| | Primary | Usable for reading |
|---|---|---|
| Replication | the server that is writable and does not replicate from another | replicas with both threads running that get everything from the primary, directly or through others; the lag adds up along the way |
| Group Replication | the member that is `ONLINE` and `PRIMARY` in a group with a majority | the other `ONLINE` members |
| Galera | one of the synced nodes, always the same as long as it is available | the other synced nodes |

**It only follows.** Promoting a replica is the job of whatever you use for that: Group Replication or Galera themselves,
Orchestrator, an operator, or a person. FunCache never changes a server.

What happens to clients when the primary changes:

- New connections go to the new primary. While there is none, they wait up to `backend.connect_timeout`, then get an error.
- Idle sessions on the old primary are closed, and those in a transaction after it ends. Clients see a lost
  connection, as they would without a proxy, and connect again with their own account.
- If the old primary does not answer at all and there is a new one, its sessions are ended after 5 seconds, even in the
  middle of a query.

When it is not certain which server is the primary, FunCache does not guess:

- Several writable servers that do not replicate from each other: the one that others replicate from is the primary.
- A former primary that comes back writable is not used, also if the current one disappears later, until another server
  replicates from it.
- A writable replica is not used because the primary stopped answering. It must have stopped replicating, which is
  what a promotion does. Still, set `read_only` on replicas.
- If the monitoring user cannot look at any server, everything stays as it is.

`funcache servers` shows what it sees, and why there is no primary is in the log and in `funcache status`.

```
  server group    server  used as  lag  sessions  version  state
  shop          db1:3306  primary  0 ms       112   8.4.13  writable
  shop          db2:3306  replica  0 ms        41   8.4.13  read-only, replicates from db1:3306
```

### The monitoring user

It needs no access to your data. FunCache keeps the password only for this account, not for those of your applications.

```sql
-- MySQL
CREATE USER funcache_mon@'%' IDENTIFIED BY '...';
GRANT REPLICATION CLIENT ON *.* TO funcache_mon@'%';
GRANT SELECT ON performance_schema.* TO funcache_mon@'%';
-- MariaDB
GRANT SLAVE MONITOR, REPLICATION MASTER ADMIN, PROCESS ON *.* TO funcache_mon@'%';
```

It can be set for all groups, for one group (`[group.monitor]`), or for one server (`[monitor.servers."db3:3306"]`).

**Finding servers.** From a replica FunCache learns its source; Group Replication and Galera list their members. A primary
knows its replicas if they set `report_host`, but MySQL shows that list only to users with `REPLICATION SLAVE`. That
privilege allows reading the binary log, and so all data. Without it, FunCache tries the addresses from which replicas
connect, with the port of the primary. If that does not fit, list the servers in `backend.address`. The addresses must be
reachable from the proxy. `discover = false` uses the listed servers only.

## Reading from replicas

```toml
[reads]
listen = "0.0.0.0:3308"
max_lag = "10s"
```

An application that can live with slightly old data connects to this port, with its usual account. The whole session is placed
on the usable replica with the fewest sessions. The normal port always leads to the primary.

FunCache does not split the queries of one session between servers. That needs assumptions about temporary tables,
variables, transactions and reading one's own writes that do not always hold.

- Replicas more than `max_lag` behind get no new sessions, and those they have are closed when idle after two seconds.
  They are used again when they are less than half of `max_lag` behind.
- Without a usable replica, sessions go to the primary, or are refused with `fallback = "refuse"`. Sessions that were
  placed on the primary for this reason stay there until the client disconnects.
- The replicas are as writable as they are without FunCache. Set `read_only` or `super_read_only` on them.

**Cached results and lag.** Results read from a replica can be used for all sessions of the group, also those on the
normal port, and the other way round. The lag counts as part of their age: with a TTL of 10 s, a result from a
replica that is 3 s behind is used for 7 s at most. So the TTL means the same everywhere: a result from the cache is
not older than that. Queries that do have to run on a replica return what is there, as always. If
the lag is unknown or longer than the TTL, results are not stored. MySQL and MariaDB report the lag in whole seconds, so
FunCache adds one second, and the time since it last looked. A TTL of 1 or 2 seconds is therefore of little use on replicas.
With `share_results = false`, sessions of the read port have results of their own.

What the servers report has limits: a MySQL or MariaDB replica that receives changes late, because the network to its source is
slow, can report no lag, since it knows only what it has received. FunCache cannot see that either.

Galera nodes count as up to a second behind.

## Server groups

One proxy can serve several databases, each with its own port. What the groups share is the process, its memory and
FoundationDB; everything else is separate: servers, rules, results, statistics, flushes. The same query of the same user in two
groups is two results.

```toml
[monitor]                   # for all groups, unless they have their own
user = "funcache_mon"
password = "..."

[[group]]
name = "shop"
listen = "0.0.0.0:3307"
[group.backend]
address = ["shop-db1:3306", "shop-db2:3306"]
[group.reads]
listen = "0.0.0.0:3308"
[group.quota]
local_size = "128MB"
shared_size = "2GB"
max_connections = 2000

[[group]]
name = "blog"
listen = "0.0.0.0:3317"
[group.backend]
address = "blog-db:3306"
```

`listen`, `backend`, `reads`, `policy`, `quota` and `tenants` are set per group; `monitor` and `prefetch` can be. The name is part of
the key of every shared result, so proxies with the same `fdb.prefix` share results between groups of the same name.
Changing a name starts with an empty cache and no rules.

Commands for one group take `--server-group shop` (`-g`), or the environment variable `FUNCACHE_SERVER_GROUP`.

### Quotas

All are optional.

| | With | Without |
|---|---|---|
| `local_size` | a part of `cache.local_size` for this group alone. It cannot push out results of others, nor they its own | the groups share what is left. The results used most stay, whoever they belong to |
| `shared_size` | when the group's results in FoundationDB reach it, no new ones are stored until some expire | only the limit for all, `fdb.max_size` |
| `max_connections` | further clients get "Too many connections" | only the limit for all, `max_connections` |

FoundationDB estimates sizes, and the proxies look every few seconds, so `shared_size` can be exceeded for a short time.
There is no quota for CPU time or for the load on the database: `max_connections` is the closest.

### Who uses what

```
$ funcache groups
  server group  queries  from cache  database time  share    saved     sent       local cache  evicted      shared cache  connections  refused
  shop           91,929       60.7%         71.3 s  54.6%  4.0 min  20.1 MB  647 KB of 4.0 MB        0  569 KB of 2.0 GB  12 of 2,000        0
  blog           68,217       60.6%         59.4 s  45.4%  3.3 min  14.9 MB            649 KB        0            368 KB           12        0
```

This is a test workload; `shop` has quotas, `blog` has none. All counters start with the proxy and cover one proxy, except for the shared cache. `funcache -g shop report --since 1h`
gives the details of one group. In Prometheus every metric has the group in the label `db_cluster`, and the
[dashboard](../contrib/grafana/funcache.json) compares the groups.

## Users as tenants

If many customers share one server, each with an account of its own, the user can be the tenant:

```toml
[tenants]                        # in a group: [group.tenants]
by = "user"

[tenants.quota]                  # for every user; all optional
local_size = "16MB"
shared_size = "100MB"
max_connections = 50

[tenants.users.big_customer]     # what is not given here stays as above
local_size = "128MB"
```

`funcache users` shows the same columns as `funcache groups`, one line per user, those with the most database time first. The metrics
`funcache_user_*{user}` cover the `tenants.metrics` busiest ones. Users appear after their first login; new accounts need no
work on the proxy.

This can be combined with server groups. The quota of the group then applies as well, to all its users together.

| | When a user reaches the quota |
|---|---|
| `local_size` | the user's own oldest results that nobody used lately are removed; results of others stay |
| `shared_size` | the user's new results are kept in local memory only, until some of the stored ones expire |
| `max_connections` | the login fails with error 1203, after the server has checked the password. Failed logins of strangers cannot use up the quota |

- `local_size` is a limit for each proxy, not a reservation: quotas may add up to more than `cache.local_size`. If memory runs
  short before a user reaches the limit, the results used most stay, whoever they belong to. Only a server group can have
  a part for itself.
- `shared_size` counts for all proxies together, after compression. The sum is exact, but a proxy reads it every few seconds, so a
  user can exceed it for a short time. Results stored before `by = "user"` was set are not counted.
- Users do not see each other's results, as always. If some share results through a user group, a result counts for the
  one whose query produced it.
- A tenant is a user name; `'app'@'10.%'` and `'app'@'%'` are one tenant.
- Refreshes count for the user whose result is refreshed, also if a different account runs them.
