# Several servers, replicas and server groups

- [One primary with replicas](#one-primary-with-replicas): FunCache finds out which server is the primary and follows it.
- [Reading from replicas](#reading-from-replicas): a second port whose sessions go to replicas.
- [Server groups](#server-groups): one proxy, or a set of proxies with a common cache, for many databases.
- [Tenants](#tenants-usage-and-limits): what every server group and every user takes, and limits for both.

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
| PostgreSQL streaming replication | the writable server with the highest timeline ([details](postgresql.md#replicas-and-failover)) | replicas on the same timeline |
| Group Replication | the member that is `ONLINE` and `PRIMARY` in a group with a majority | the other `ONLINE` members |
| Galera | one of the synced nodes, always the same as long as it is available | the other synced nodes |

**One server for writes, for all proxies.** With Galera, or Group Replication with several primaries, or two servers that replicate from each other, every one could take writes, but writes on several nodes at once conflict, and commits fail. So the proxies of a server group agree on one, in [FoundationDB](shared-cache.md): the first choice counts for all, also for proxies that start later, and it changes only when one of them cannot use that server. The others follow within milliseconds. If it has changed 5 times within a minute, it stays, so that two proxies that reach different servers do not take turns.

Without FoundationDB, or while it does not answer, each proxy keeps the server that it uses, and takes the first usable one of `backend.address` at the start: then a proxy that was started later can write to another one. `funcache servers` says who has chosen.

If something else chooses the server for writes too, such as HAProxy in front of Percona XtraDB Cluster for other applications, both should do it in the same way:

```toml
[backend]
address = ["pxc-0:3306", "pxc-1:3306", "pxc-2:3306"]
writer = "first"
```

Then each proxy always uses the first one in the list that is usable, and goes back to it when it is there again. Servers behind one name are in the order of their addresses.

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
-- PostgreSQL
CREATE ROLE funcache_mon LOGIN PASSWORD '...';
GRANT pg_monitor TO funcache_mon;
```

If FunCache should also [follow changes](invalidation.md), use a separate account for that in `[invalidation]`, since it can read all data.

The monitoring user can be set for all groups, for one group (`[group.monitor]`), or for one server (`[monitor.servers."db3:3306"]`).

**Finding servers.** From a replica FunCache learns its source; Group Replication and Galera list their members. A primary
knows its replicas if they set `report_host`, but MySQL shows that list only to users with `REPLICATION SLAVE`. That
privilege allows reading the binary log, and so all data. Without it, FunCache tries the addresses from which replicas
connect, with the port of the primary. If that does not fit, list the servers in `backend.address`. The addresses must be
reachable from the proxy. `discover = false` uses the listed servers only.
Other programs that read the binary log can show up as a server that does not answer. It is never used, and does no harm.

**A name with several addresses,** such as a headless Service of Kubernetes: with `[monitor]`, and always with MongoDB, each address is a server, as if all of them were in the list. So one name is enough, and nobody has to change the configuration when servers come and go:

```toml
[backend]
address = "db-nodes.shop.svc:3306"
```

- FunCache looks the name up again every 5 seconds. A new address is a new server. An address that is gone is dropped as soon as its server does not answer any more; while it still answers, it stays. If the lookup fails, everything stays as it is.
- With `tls = "verify"`, the certificate of each server must be valid for the name in the configuration. Servers that FunCache finds by other means are checked against the address by which it has found them.
- `[monitor.servers."db-nodes.shop.svc:3306"]` counts for all servers behind the name.
- If a name has IPv4 and IPv6 addresses, FunCache uses one kind: the one with more addresses, otherwise IPv4.
- `funcache servers` shows the name behind each address; in `/v1/servers` and `/v1/state` it is `configured_as`.
- The name should lead to servers of one cluster only, and not to a balancer that chooses among them.

Without `[monitor]`, FunCache knows nothing about roles and treats the name as one server, as before: each connection goes to the first address that answers.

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

`listen`, `backend`, `reads`, `policy`, `quota`, `user_quota` and `user_quotas` are set per group; `monitor` and `prefetch` can be. The name is part of
the key of every shared result, so proxies with the same `fdb.prefix` share results and cache nodes between groups of the same name.
Changing a name starts with an empty cache and no rules.

Commands for one group take `--server-group shop` (`-g`), or the environment variable `FUNCACHE_SERVER_GROUP`.

### Users instead of ports

Groups can share a port. The name of the user then decides which group a session belongs to, so that there can be many databases
behind one address:

```toml
[[group]]
name = "shop"
listen = "0.0.0.0:3307"          # for everyone who is not named below
[group.backend]
address = "shop-db:3306"

[[group]]
name = "blog"
listen = "0.0.0.0:3307"          # the same port
users = ["blog", "blog_admin"]
[group.backend]
address = "blog-db:3306"
```

- At most one group of a port can be without `users`. If all have them, other users are refused with error 1045.
- A client learns the version of the server before it says who it is. It is that of the group without `users`. So put only
  servers of the same kind on one port: not MySQL together with MariaDB.
- `reads.listen` can be shared in the same way.
- Changing the user on an open connection works within a group. For a user of another group, the client must connect again.

## Tenants: usage and limits

[Why and how to share one caching tier](tenants.md) has a page of its own; here are the details.

A tenant is a whole server group, or a user in it. **Both are always counted, and nothing is limited unless you say so.** Limits can be set for the
group, for every user, for some users, or for all of these at the same time; then each of them applies. Without `[[group]]`, "the group" is
everyone who uses the proxy.

```toml
[quota]                      # the group as a whole ([group.quota] with several groups)
shared_size = "2GB"
request_units = 50000

[user_quota]                 # every user, each on its own
local_size = "16MB"
max_connections = 50

[user_quotas.big_customer]   # one user; what is not given here stays as above
local_size = "128MB"
request_units = 5000
```

| | Group | User |
|---|---|---|
| `local_size` | a part of `cache.local_size` for this group alone, in each proxy. It cannot push out results of others, nor they its own | a limit in each proxy, with no memory set aside. The user's own oldest results that nobody used lately make room for new ones |
| `shared_size` | when the results in the shared cache reach it, no new ones are stored until some expire. They are still kept in local memory | the same |
| `max_connections` | further clients get error 1040, "Too many connections" | error 1203, after the server has checked the password: failed logins of strangers cannot use up the limit |
| `request_units` | queries wait when the units are used up, see below | the same |
| `database_*` | queries to the database wait, and fail after `database_wait`, see [below](#limits-of-the-database) | the same |
| `suspended` | refuses everyone | refuses the user, with error 3118 |

`shared_size`, `max_connections`, `request_units` and `database_*` are for all proxies together that use the same FoundationDB; without it, for each proxy.

### Space

| | All | One group | One user |
|---|---|---|---|
| Local memory, per proxy | `cache.local_size` (256 MB, at least 1 MB) | `quota.local_size`, reserved | `local_size`, a limit |
| Shared cache | `node.size` (1 GB) of all [cache nodes](shared-cache.md) together | `shared_size` | `shared_size` |

- Groups without a part of their own share what is left of `cache.local_size`. The results that [save the most time](design.md#what-leaves-when-memory-is-full) stay, whoever they belong to.
  The parts of all groups must fit, and leave 1 MB.
- Limits of users may add up to more than there is.
- With `cache.compress`, the compressed size counts, so [more results fit](design.md#compressed-results).
- Sizes in the shared cache are those of the compressed results, and 200 bytes for each. When a node is full, it removes the results that [save the least time](design.md#what-leaves-when-memory-is-full), whoever they belong to.
- The proxies look at the sizes about once per second and add what they store in between. A limit can be exceeded by what the other proxies
  store in that second. When it has been reached, storing starts again below 95%.

### Request units

`request_units` limits **what the cache does** for a group or user per second. Answers from the cache count as well: a result that is asked for all the
time can keep a proxy busy without a single query on the database.

One unit is a small answer from local memory. The rest is in proportion to the processor time that the proxy needs:

| | Units | and for each 100 KB of the result |
|---|---|---|
| answer from local memory, or from another client's running query | 1 | 1 |
| answer from the shared cache | 7 | 5 |
| query passed to the database, result not kept | 2 | 2 |
| query passed to the database that fills the cache, or a refresh | 3 | 4 |
| storing a result in the shared cache, in addition | 15 | 10 |

In our measurements one processor core did 35,000 to 50,000 units per second. `funcache groups` and `funcache users` show what is used now,
which is the best start for choosing a limit. How long queries run on the database does not matter here, and the work of the FoundationDB servers is
not part of the numbers.

```toml
[user_quota]
request_units = 1000             # per second, on average
burst_request_units = 5000       # the most per second while there are savings; default: 4 times request_units
burst_seconds = 900              # units that are not used are saved, up to what is earned in 900 s
```

It works like the CPU credits of Amazon's T2 machines: a user earns 1000 units every second and saves what is not used, here up to 900,000.
New ones start with full savings. With savings they can use up to 5000 per second; without, what they earn.

- A query starts if there is anything left and is never stopped. If it takes more than there is, the next ones wait until that is earned.
- Statements in a transaction or with locked tables do not wait, since others may be waiting for their locks. What they use counts.
  `BEGIN` waits instead. `COMMIT`, `SET`, `SHOW` and the like do not.
- Refreshes and storing count for the user whose result it is. Refreshes stop while there is nothing left.
- While FoundationDB does not answer, each proxy applies the limit alone.

### Limits of the database

Servers have little to keep one tenant from taking all of the machine. FunCache can do it for the queries that go through it. These limits are for
**queries that reach the database**; answers from the cache are free, so a tenant at its limit still gets those at once.

```toml
[user_quota]                     # every user; or [quota], [user_quotas.NAME], or all of them
database_running = 5             # queries at the same time
database_time = 0.5              # seconds of run time per second: half a query at any time, on average
database_queries = 200           # per second
database_timeout = "30s"         # the longest run time of one query
database_wait = "10s"            # wait this long for a turn, then fail; 0s = as long as it takes
```

| | Good for | Note |
|---|---|---|
| `database_running` | protecting the server. The best one to start with | First come, first served |
| `database_time` | a fair share over a longer time | See below: it can hit the victim |
| `database_queries` | floods of small queries | |
| `database_timeout` | runaway queries | The server ends them. The other limits cannot |

- **Which numbers?** `funcache users` and `funcache usage --since 7d` show what is normal. Then try the limits with `database_trial = true`: nothing waits or fails,
  but *would wait* and *ran too long* are counted. (Each query is looked at by itself, so take them as an estimate.)
- **Bursts.** Time and queries that are not used are saved, up to what is earned in `burst_seconds` (900), as with request units. With savings, four times the limit can be used;
  `burst_database_time` and `burst_database_queries` change that. New tenants start with full savings. For a strict limit, set `burst_seconds = 1`.
- **Waiting too long** gives error 1226 with the name of the limit. The connection stays usable, and in a transaction it never happens.
  If a client goes away while waiting, its query is not run.
- **Transactions**: statements in one do not wait, since others may be waiting for their locks. They count, and `BEGIN` waits, or with `autocommit=0`
  the first statement. So more than `database_running` can run for a while.
- **Clients that want the same result** share one turn. Refreshes ahead of expiry only use what is free.
- **Several proxies** divide `database_running` by how many queries want to run on each. They tell each other every 2.5 s (`fdb.exchange_interval`), so it can be exceeded for that long
  when the load moves. Each proxy with queries may run at least one.

**Only one query is the problem?** [A rule for its pattern](query-rules.md) can limit or block it, or give it more time than `database_timeout` allows the others.

**Database time can hit the victim.** If one tenant slows the server down, the queries of all others take longer, and use up more of their time. Waiting for locks counts too. Combine it with
`database_running`, or set it for those who cause the load.

**How a query is ended.** FunCache sets `max_execution_time` (MySQL) or `max_statement_time` (MariaDB) for the sessions of the tenant, so the server ends the query itself, even if the
proxy is gone. It needs no other account, and one more round trip when a session starts to use the database.

- **MySQL ends only `SELECT`**, also those with `FOR UPDATE`. Writes, DDL and procedures run on; if they take too long, *ran too long* counts them. MariaDB ends all statements.
- The client gets the error of the server, 3024 or 1969. If it sets a shorter limit itself, that applies. A longer one does not, but comes back when the limit is removed.
- Within one statement a client can still ask for more: with the hint `MAX_EXECUTION_TIME(n)`, or `SET STATEMENT max_statement_time` in MariaDB. This is
  protection against accidents, not against users who want to get around it.

```
$ funcache users
...
Limits of the database
  user     server group  running  waiting  queries/s  time/s  longest  waited      for  failed  ended by server
  reports          demo   0 of 2        0          -       -    5.0 s      60  5.7 min       0                0
```

**Does it help the others?** In our test, 8 clients of the user `shop` read single rows while 32 clients of `reports` ran reports over 20,000 rows each, nothing cached:

| `reports` | `shop`: queries/s | Median | 99% | `reports`: median |
|---|---|---|---|---|
| idle | 8,147 | 0.94 ms | 1.85 ms | |
| no limit | 4,558 | 1.59 ms | 4.34 ms | 1.3 s |
| `database_running = 2`, `database_timeout = "5s"` | 7,746 | 0.98 ms | 2.08 ms | 7.4 s, mostly waiting |

One run of 8 seconds each, with MySQL 8.4, FunCache and the clients on the same 8 CPUs. Take it as an example, not as a benchmark.
The limits cost FunCache about 2 µs of processor time for each query that goes to the database, and nothing we could measure for cached results.

### Changing limits while running

```bash
funcache set quota --request-units 50000 --shared-size 2GB           # the group; other limits stay
funcache set quota --user big_customer --max-connections 200         # one user
funcache set quota --user '*' --local-size 16MB                      # every user without a value of its own
funcache set quota --user reports --database-running 2 --database-timeout 1m
funcache set quota --user big_customer --max-connections default     # as configured; 0 = no limit
funcache unset quota --user big_customer                             # everything as configured
funcache suspend big_customer                                        # ends the sessions, refuses logins
funcache resume big_customer                                         # suspend --everyone: the whole group
```

They apply at once and on all proxies, and are kept with the rules: in FoundationDB, or in `policy.file`. `funcache rules` lists them. With several server
groups, add `-g NAME`. What is set for one user counts more than what is set for every user. The same is possible over HTTP:
`PATCH /v1/rules/quota` and `/v1/rules/quota/{user}` with, for example, `{"request_units": 5000}`.

When a group gets a part of local memory, or gives it back, its results in local memory are dropped. Changing the size of the part keeps them.

### Who uses what

```
$ funcache groups
  server group    units  share  queries  from cache  database time    saved     sent        local cache  evicted       shared cache  connections  refused    limit  saved up  waited
  shop          432,519  86.6%  111,899       57.8%         75.7 s  3.7 min  24.5 MB  862 KB of 16.0 MB        0  1.0 MB of 20.0 MB           12        0        -         -  -
  blog           66,775  13.4%   11,348       46.1%         13.3 s   18.8 s   2.4 MB             157 KB        0             167 KB            6        0  3,000/s         0  2.9 min
```

```
$ funcache users
  user    server group    units  share  queries  from cache  database time    saved     sent       local cache  evicted  shared cache  connections  refused  limit  saved up  waited
  acme            shop  246,022  49.3%   66,053       58.7%         43.2 s  2.2 min  14.4 MB  493 KB of 4.0 MB        0        561 KB     13 of 50        0      -         -  -
  birch           shop  186,528  37.4%   45,863       56.6%         32.5 s   89.6 s  10.0 MB  369 KB of 4.0 MB        0        479 KB     10 of 50        0      -         -  -
  delta           blog   59,502  11.9%    9,943       45.2%         11.8 s   15.1 s   2.1 MB            134 KB        0        137 KB            2        0      -         -  22.5 s
  cobalt          blog    7,273   1.5%    1,405       52.7%          1.5 s    3.7 s   318 KB             23 KB        0         23 KB            4        0  300/s         0  2.5 min
```

This is a test workload on two proxies: `blog` as a whole has a limit of 3,000 units per second, and its user `cobalt` one of 300. `delta` has none and
waited because of the group. All counters start with the proxy and cover one proxy, except for the shared cache. `funcache -g shop report --since 1h`
gives the details of one group. In Prometheus every metric has the group in the label `db_cluster`; `funcache_user_*{user}` cover the
users with the most units lately, 20 unless `stats.metrics_users` says otherwise. The [dashboard](../contrib/grafana/funcache.json) compares groups and users.

- Users appear after their first login; new accounts need no work on the proxy.
- A user is a name; `'app'@'10.%'` and `'app'@'%'` are the same one.
- Users do not see each other's results, as always. If some share results through a user group, a result counts for the
  one whose query produced it, and one of them may have to wait for a query that another one is waiting to run.
- To give users servers of their own, use [groups on one port](#users-instead-of-ports).

## Usage by hour

```
$ funcache usage --since 30d
$ funcache usage --since 30d --users
$ funcache usage --since 24h --hours --user big_customer
```

This adds up all proxies and survives their restart: units, queries, share from the cache, database
time, time saved, bytes sent, time that queries waited, and the highest size in the shared cache and number of connections. `--json` is for billing and
the like; hours are in UTC. The records are kept for 400 days in FoundationDB. Without it, each proxy remembers its own last 48 hours.
Proxies add to them every 10 seconds. If one is killed, its last seconds are missing.
The number of connections is the most at one time, even if that lasted only a moment.
