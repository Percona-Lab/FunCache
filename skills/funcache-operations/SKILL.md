---
name: funcache-operations
description: Install, configure and run the FunCache proxy for MySQL and MariaDB. Configuration file, monitoring user, replicas and failover, several databases (server groups), limits for users and groups, cache nodes (a cache that proxies share), FoundationDB, Prometheus and Grafana, large numbers of connections. Use when asked to set up or change a FunCache deployment.
license: Apache-2.0
metadata:
  source: https://github.com/Percona-Lab/FunCache
---

# Running FunCache

FunCache is experimental: tell people so before it goes in front of a production database.

The settings with their defaults are in `funcache.example.toml` of the repository, or the MCP resource `funcache://docs/configuration`. Do not invent settings; FunCache
does not start with unknown ones.

## Set up

1. Build it, or without FoundationDB: `cargo build --release --no-default-features`.
2. The smallest configuration:

   ```toml
   listen = "0.0.0.0:3307"
   [backend]
   address = "db1:3306"
   [policy]
   file = "/var/lib/funcache/rules.toml"   # keeps rules without FoundationDB
   ```
3. `funcache serve -c funcache.toml`, then connect with the usual user and password: `mysql -h PROXY -P 3307 -u app -p`.
4. Accounts limited to a host must allow the address of the proxy. FunCache stores no passwords of applications.
5. Nothing is cached yet. Go on with the skill `funcache-tuning`.

## Decisions

| Question | Answer |
|---|---|
| Where to run it | On each application server, with a Unix socket, and cache nodes that share the results of expensive queries: `contrib/app-server/`, `docs/deployment.md`. Or a few central ones |
| With FoundationDB and cache nodes? | With several proxies. FoundationDB holds rules, limits and the list of nodes; the results are on the cache nodes. With one proxy, local memory and a rules file are enough |
| `cache.local_size` | As much as the results in use need, plus about 300 bytes for each. Fragmentation and statistics are taken from it; the program needs about 15 MB and 14 KB per connection on top. `report` says if results had to be removed too early. When it is full, results that are cheap to make again leave first |
| In a container | `memory.limit = "auto"` and `cache.local_size = "60%"`: FunCache then stays within the limit of the container. Which limit fits: "Memory in a container" in `docs/running.md` |
| Replicas | List all servers in `backend.address`, give `[monitor]` an account, and set `[reads] listen` for a port that reads from replicas. For PostgreSQL the account needs `pg_monitor` |
| Several databases | One `[[group]]` each, with its own port. Rules, results and figures are separate |
| End results when data changes? | `[invalidation]`: needs `binlog_format = ROW` and an account that can read the binary log, and so all data. PostgreSQL: `wal_level = logical` and a role with `REPLICATION`. Off by default. If the log is not available: `writes = true` ends results at writes that pass through FunCache, and misses all others |
| Limits | None by default. Look at `funcache usage --since 7d` first; then `funcache set quota --user '*' --max-connections 100` |

FunCache follows the primary. It never promotes a server: something else must do the failover. Clients connect again after it.

## Share results between proxies

1. A FoundationDB cluster, 8.0.1 or 7.4.8, with the client library of the same version beside FunCache, on three machines if it should survive the loss of one: `configure new double ssd`, then `coordinators auto`. It stays small. Never run `configure new` on a cluster that is in use: it is for an empty one. For three copies, which survive the loss of two machines: five machines and `triple`; see "More copies in FoundationDB" in `docs/shared-cache.md`.
2. **At least one cache node**, or nothing is shared: `funcache node -c node.toml`, see `contrib/cache-node/`:

   ```toml
   [fdb]
   cluster_file = "/etc/foundationdb/fdb.cluster"
   [node]
   listen = "10.0.0.5:3390"    # reachable for all proxies, and for nobody else
   size = "8GB"
   ```
3. In the proxies, `[fdb]` with the same `cluster_file` (and `prefix`, if set). They find the nodes by themselves: `funcache status`, under `shared_cache.nodes`.

- **Add a node:** start it. **Remove or restart one:** stop it with SIGTERM, one at a time; it hands its results to the others first (`node.leave_time`). Nothing is lost if the others have room. Go on with the next one when `/readyz` of this one says 200 (`[health]`): then it has its results back.
- **The address of a node can change** (containers): give it a name, `node.name` or `--node-name`, so that it has the same results again.
- **A node that is lost** costs its part of the results, 1/n with n nodes of the same size. Nothing has to be done.
- Who can read FoundationDB can read all shared results: limit access to both ports.
- **Builds until December 2026** kept results in FoundationDB, without cache nodes. Settings for them moved from `[fdb]` to `[shared]`; the log names those that have no effect any more.

Details: `docs/shared-cache.md`, or the MCP resource `funcache://docs/shared-cache`.

## Follow changes in the database

1. Check the server: `SELECT @@log_bin, @@binlog_format`. MariaDB needs both set; replicas and Galera nodes need `log_slave_updates`.
2. Ask before creating the account, since it can read all data. MySQL: `GRANT SELECT, SHOW VIEW, REPLICATION SLAVE, REPLICATION CLIENT ON *.*`. MariaDB:
   `GRANT SELECT, SHOW VIEW, REPLICATION SLAVE, BINLOG MONITOR ON *.*`.
3. `[invalidation] enabled = true, user, password`, or `[group.invalidation]` for one group. Restart.
4. `funcache changes` must show no `PROBLEM`, and the tables that change. Then lengthen TTLs step by step.

Details, limits and a list of checks for a real project: `docs/invalidation.md`, or the MCP resource `funcache://docs/invalidation`.

## Keep a tenant from overloading the database

1. See what is normal: `funcache users`, `funcache usage --users --since 7d`.
2. Try first: `funcache set quota --user reports --database-running 2 --database-timeout 1m --database-trial true`, and look at *would wait* and *ran too long* in `funcache users`
   after a typical period.
3. Then `--database-trial false`. Queries wait for up to `database_wait` (10 s) and then fail with error 1226.

Start with `database_running`. `database_time` alone can hit the victims of a slow server. On MySQL, `database_timeout` ends only `SELECT`. All of them are described in
`docs/server-groups.md`, or the MCP resource `funcache://docs/server-groups`.

## Protect the admin interface

It listens on 127.0.0.1:3380 only. For any other address a token is required:

```toml
[admin]
listen = "0.0.0.0:3380"
token = "..."          # may change everything
read_token = "..."     # may only look; for dashboards, and assistants that should not change anything
mcp = "full"           # or "read", "off"
```

It speaks plain HTTP. Across untrusted networks, use a tunnel or a proxy with TLS in front. Do not put tokens into the repository of an application; use an environment variable.

## Upgrade

1. `funcache status` shows the version: year, month, and release in that month.
2. Read *Before you upgrade* of **every** later release in https://github.com/Percona-Lab/FunCache/blob/main/docs/releases.md, and tell the user what has to be done.
3. Replace proxies and cache nodes one after another, unless the notes say all at once. Each restart ends connections and empties the local cache of that proxy, so the database gets more queries for a while.

## Watch it

- Prometheus: `GET /metrics`, dashboard in `contrib/grafana/funcache.json`. Its second row counts what is broken now.
- Alert on: no primary server, changes not followed, FoundationDB or a cache node not answering, queries waiting for a limit, database time saved near zero or negative.
- After every change: `funcache report --since 10m`.

## Start, stop, containers

All of it in `docs/running.md` (`funcache://docs/running`). Off by default.

- **Kubernetes, load balancers, supervisors:** `[health] listen`, then `/livez` and `/readyz`, without a token. A proxy stays ready while its database is away: that is on purpose. Do not check the SQL port.
- **One name for all database servers:** with `[monitor]`, every address behind a name in `backend.address` is a server, looked up again every 5 s. `docs/server-groups.md`.
- **Replace a proxy without failed transactions:** `[shutdown] delay` (longer than the load balancer needs to notice) and `drain` (longer than the longest transaction), then SIGTERM. Whoever kills the process afterwards must wait `delay` + the longer of `drain` and `node.leave_time` + 5 s.
- **Passwords from files:** `password_file`, `user_file`, `token_file`, `read_token_file`. New content counts from the next login on.
- **Change the configuration without a restart:** `funcache check -c FILE`, then `funcache reload` (or SIGHUP). A wrong file changes nothing. `restart_needed` in the answer lists settings that only count at the start. Changed certificates need nothing. `error_group` names the server group with the mistake, `errors` has all mistakes. `skip_invalid_groups = true` lets the other groups work meanwhile: suggest it if teams change their groups independently.
- **Logs:** `FUNCACHE_LOG_FORMAT=json` for programs. `funcache log info,funcache=debug` shows more until the next restart; set it back to `info` afterwards, since `debug` can have values of queries.
- **TLS:** `[admin.tls]`, then `funcache --admin https://HOST:3380 --ca FILE`. `[health.tls]` changes the checks to HTTPS, too. FoundationDB: `FDB_TLS_*` variables, and `:tls` after each address in the cluster file.
- **A proxy was added and gets no work:** connection pools stay with the old ones. `connection_max_age = "30m"`, or the maximum age in the pool.
- **"This rule is managed by ...":** it comes from files, through a program. Change it there. `--force` lasts until the next synchronization only, so ask before using it. `suspend` and `set query --blocked true` always work. `docs/managed-rules.md`.
- **Keep or move rules:** `funcache export`, `funcache import`. A server group is gone: `funcache -g NAME purge` removes its data; ask first.
- **What is wrong?** `funcache state`: `problems` with codes, severity and since when; the codes are explained in `docs/running.md`. `funcache_problems` in `/metrics` for alerts. Over MCP, `overview` begins with them.
- **Add proxies automatically:** by the metric `funcache_load`, from 0 to 1: the larger of processor time and connections, as parts of what the process may use. For connection pools to use the new ones, set `connection_max_age`.
- **Which of several Galera nodes takes the writes?** `backend.writer`: `"keep"` (default) stays with one while it is usable, and with FoundationDB it is the same for all proxies; `"first"` always uses the first usable one of `backend.address`.
- **Read-only cluster file of FoundationDB:** `fdb.state_dir`, a writable directory for each process.

## Test another server with the real load

`[mirror]` with `address`, `user` (may only read) and `password` sends copies of the clients' SELECTs to another server: a new version, new hardware, a compatible database.
Clients never wait for it; what it cannot take is dropped. No writes are sent, so let it replicate from the primary.

- `percent = 0` in the configuration, then `funcache mirror on --percent 10`, look at `funcache mirror`, and go up. More than 100 sends queries several times.
- `queries = "all"` is the load without a cache, `"misses"` the load that the database really has.
- `address` can list the nodes of a cluster. They get equal parts.
- `BEGIN` and `COMMIT` are sent, too, so snapshots last as long as those of clients. Each open transaction needs a connection: raise `connections` if queries are dropped as `late`.
  `--transactions false` runs each query by itself, to compare.
- `funcache mirror` lists errors with an example, and times next to those of the database. Results are not compared.
- PostgreSQL: a role with `pg_read_all_data`. Connections are per database. Queries in pipelines with `Flush` are not sent. A hot standby refuses `SERIALIZABLE`.

## Many connections

- Every client has a connection of its own to the server, active or not. The server must allow as many (`max_connections`), and pays for each:
  MySQL 8.4 took about 360 KB for an idle one in a test. FunCache itself needs about 12 KB.
- The proxy allows 10,000 clients by default: `max_connections`.
- Above about 28,000 connections from one proxy, set `backend.source` to several local addresses.
- Two open files per client. FunCache raises its limit as far as the system allows (`LimitNOFILE` in systemd).
- `[pool]` reuses connections of clients that left. It helps applications that connect for every request, not those with many idle connections.

More in `docs/connections.md` of the repository.
