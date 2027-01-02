# Starting, stopping, and containers

How to run FunCache where something else starts and stops it: Kubernetes, Docker, Nomad, systemd, a script. Everything here is off by default, and nothing depends on a particular one of them.

| You want | Setting |
|---|---|
| to know whether a process works, and whether clients should come to it | [`[health]`](#health-checks) |
| to replace a proxy without failed transactions | [`[shutdown]`](#stopping-without-failed-transactions) |
| passwords that are not in the configuration, and can change | [`..._file`](#passwords-and-tokens-from-files) |
| other settings without a restart | [`funcache reload`](#changing-the-configuration) |
| a program that asks how FunCache is | [`GET /v1/state`](#state-for-programs) |
| a cluster file of FoundationDB that cannot be written to | [`fdb.state_dir`](#the-cluster-file-of-foundationdb) |
| a container | [the image](#the-container-image) |
| logs for a program, or more of them for a while | [`FUNCACHE_LOG_FORMAT`](#logs) |
| TLS for the admin interface, metrics and FoundationDB | [`[admin.tls]`](#tls-for-the-admin-interface-and-foundationdb) |
| connection pools to use proxies that were added | [`connection_max_age`](connections.md#proxies-that-were-added) |

For Kubernetes, an [operator](https://github.com/Percona-Lab/FunCache-Operator) uses what is on this page.

## Health checks

```toml
[health]
listen = "0.0.0.0:3381"
```

`funcache serve` and `funcache node` both answer there, for everybody and without a token. So nothing confidential is there, unless you ask for it with `metrics = true`: `/metrics` has names of users and texts of queries, without their values.

| | 200 | 503 |
|---|---|---|
| `/livez` | the process works | nothing has moved for 20 s: start it again |
| `/readyz` of a proxy | send connections here | it starts (`starting`) or is about to stop (`draining`) |
| `/readyz` of a cache node | proxies use it, and it has its results back from the other nodes | `starting`, `joining` (FoundationDB does not answer yet), `refilling`, `stopping` |

The answer has the reasons: `{"ready":false,"reasons":["draining"]}`.

**A proxy stays ready when its database or FoundationDB is away.** It may still have answers in its cache, and may work for other databases. Sending the clients elsewhere would not help, as the other proxies miss the same database. Watch the [metrics](monitoring.md) for that.

Do not check the port for SQL instead: each check can open a connection to the database.

**So cache nodes can be replaced one after another without losing results:** stop one, start it again, and go on with the next when `/readyz` of the first says 200. It waits for the others at most `node.ready_wait`, 60 s by default. A new cluster and a single node are ready at once. Once ready, a node stays so until it stops.
In our test with three nodes of 256 MB, each 60% full of results of 30 KB, and with queries all the time, 99% of the results were still there after all three had been replaced. The fuller they are, the less fits: while one of three is away, the other two hold half as much again. With results of 100 KB, which do not fill small nodes evenly, it was 92% to 99%.

## Starting in any order

A proxy starts while its database or FoundationDB is away, and serves what it can. A cache node waits until FoundationDB answers, and a proxy with a `[node]` section serves its clients meanwhile. With `[health]`, both also wait for a cluster file that is not there yet, is empty or incomplete. Names are looked up again for each new connection, so a server may come back with another address.

FunCache ends at the start only for what waiting cannot repair: a mistake in the configuration, a port in use, a file with a password that cannot be read.

## Stopping without failed transactions

```toml
[shutdown]
delay = "10s"
drain = "60s"
```

After SIGTERM:

1. `/readyz` says 503 at once. Everything else goes on for `delay`, also for new connections, because a load balancer needs a moment to notice. It should be longer than the load balancer takes: in Kubernetes, some seconds; otherwise the time between its checks times the number that must fail.
   Following changes in the database goes to another proxy right away.
2. Then the ports close, and `drain` begins. Connections that are idle and not in a transaction are closed during the first third, not all in the same second.
3. Who is in a transaction or a query, or has `LOCK TABLES`, finishes that first. Connections with something that ends with them, such as a temporary table, a lock by name or `LISTEN`, are closed after 80% of the time.
4. What is left after `drain` is cut. The log says how many, and of which users.

A cache node in the same process [hands over its results](shared-cache.md#adding-removing-and-losing-nodes) at the same time. A second signal ends everything at once.

Whoever sends the signal has to wait long enough before it kills the process: `delay` + the longer of `drain` and `node.leave_time` + 5 s. That is `terminationGracePeriodSeconds` in Kubernetes, `docker stop -t`, and `TimeoutStopSec` of systemd.

**What clients see.** Their next query after the connection was closed fails, as it does when a server closes an idle connection. Connection pools and most applications handle that, if they check a connection before they use it or connect again before the first query of a transaction. FunCache says why, where drivers understand it:

| | |
|---|---|
| MySQL 8.0.24 and later | error 4031, as the server itself does for idle connections |
| MariaDB, older MySQL | closed without a word |
| PostgreSQL | `57P01`, `admin_shutdown` |
| MongoDB | error 91, `ShutdownInProgress`, which drivers take as a reason to repeat the operation on another connection |

In our test, 50 clients with short transactions ran through a load balancer while the proxy was replaced twice. None of about 12,000 transactions failed with MySQL, and none with MariaDB, PostgreSQL or MongoDB (20 clients). `/metrics` has `funcache_draining` and `funcache_drained_connections_total`, by whether connections were `idle`, `finished` first, or were `cut`.

## Passwords and tokens from files

Each account in the configuration can come from files: `user_file` and `password_file` in `[monitor]`, `[monitor.servers.*]`, `[invalidation]`, `[prefetch]` and `[mirror]`, also in a server group; `token_file` and `read_token_file` in `[admin]`.

```toml
[monitor]
user_file = "/run/secrets/monitor/user"
password_file = "/run/secrets/monitor/password"

[admin]
token_file = "/run/secrets/funcache/token"
```

- One line end at the end of the file is ignored.
- **A changed file counts from the next login on**, without a restart. Connections that are open stay.
- **The order does not matter** when you change a password in a file and in the database: while the new one does not work, FunCache goes on with the one that worked before, and says so in the log. It knows that one only until it is restarted.
- **A file for tokens can have several**, one in each line, and all are valid. So add the new one, change the clients, and remove the old one.

## Changing the configuration

Change the file, then tell the proxy:

```sh
funcache check -c /etc/funcache.toml   # valid? opens no port, connects to nothing
funcache reload                        # or: kill -HUP, or POST /v1/reload
```

Where nobody can do that, `reload_interval = "5s"` lets FunCache look by itself. A file with something wrong in it is then tried again each time, since a file that it names, such as `monitor.password_file` or `backend.ca`, may come later. The log has each error once.

**All or nothing:** the whole file is checked first, certificates are read, and new ports opened. If anything is wrong, the proxy goes on with what it has and says why: in the answer, in the log, and as `error` in `funcache status`.

**Which server group?** `error_group` beside it has the name of the `[[group]]` with the mistake, or `null` if it is in no group. `errors` has all that were found, as `{"server_group", "message"}`, with those in no group first. So a program can take back the settings of one tenant only. A file that is not valid TOML cannot be divided into groups, so its error is in none; neither are errors in a file without `[[group]]`.

### One tenant's mistake

With several server groups, this keeps one mistake from stopping the others:

```toml
skip_invalid_groups = true
```

Or the environment variable `FUNCACHE_SKIP_INVALID_GROUPS=true`, or `--skip-invalid-groups`; it is on if any of them says so. **Use the variable while proxies of 27.1.2 or older read the same file,** such as during an upgrade: they do not know the setting and refuse the whole file, but they ignore the variable. An empty variable counts as not set, as for all that begin with `FUNCACHE_`.

- **At the start,** the proxy works without the groups that have a mistake.
- **When the file changes,** a group with a mistake goes on with the settings that it had. A new one is left out.
- **If two groups do not fit together,** such as both with the same port, the one is wrong that is new or has changed.

Each of them is the problem `GroupInvalid` in [`GET /v1/state`](#state-for-programs), and in `errors`. Mistakes are those in the settings, files that cannot be read, and addresses in `listen` that cannot be opened. A database that does not answer is none.

It stays all or nothing for what is not in a `[[group]]`, for a group without a `name`, and if no group would be left. `funcache check` always fails for any mistake.

**Connections stay.** What becomes of them:

| Changed | Connections that are open |
|---|---|
| a new server group | – |
| a group that is gone, or has another name | end when they are idle and not in a transaction, as when a proxy [stops](#stopping-without-failed-transactions), within `drain` |
| `backend.address` | end in the same way if their server is not in the list any more |
| limits in `[quota]` | stay, also if there are more than allowed now |
| everything else | stay, and use the new settings from the next query on |

Results in the cache stay, except when `[invalidation]` changes in what it follows: what was stored before is not used any more.

**These need a restart.** They keep their old value, everything else in the file is used, and `restart_needed` has their names:

`name`, `threads`, `socket_mode`, `cache.max_result`, `policy.file`, `protocol`, `admin.listen`; in `[fdb]` `cluster_file`, `state_dir`, `prefix` and `timeout`; and all of `[health]` and `[node]`. So nothing of a process that is only a cache node changes while it runs: it only says what would.

**Certificates need no signal:** `tls.cert`, `tls.key`, those in `[admin.tls]` and `[health.tls]`, `backend.ca` and `mirror.ca` are read again within about 2 seconds after they have changed, and count for new connections. If a new one cannot be used, such as a certificate without its key yet, the old one stays in use. [Passwords and tokens](#passwords-and-tokens-from-files) need none either.

`config` in `funcache status` and in `GET /v1/state` has the SHA-256 of the file in use (`applied`) and of the last one that was read (`seen`). Compare them with `sha256sum` of yours.

## State for programs

`GET /v1/state`, or `funcache state`, has the state of a proxy in a form that stays: with the same `format`, fields are added, but none goes or changes its meaning. `read_token` is enough. It answers at once, also while databases or FoundationDB are away, because it is put together once per second beforehand.

A process that is only a cache node has it on the port of `[health]`, if `metrics = true`.

```json
{
  "format": 1, "name": "shop-0", "node": "a7d2…", "role": "proxy",
  "version": "27.1.3", "tree": "…", "wire": 1, "started": "2027-01-02T10:00:00Z",
  "config": { "applied": "sha256:…", "seen": "sha256:…", "error": null, "error_group": null, "errors": [],
              "restart_needed": [] },
  "draining": false,
  "connections": { "open": 120, "active": 4, "in_transaction": 2, "max": 10000 },
  "foundationdb": { "configured": true, "available": true, "client": "8.0.1", "server": "8.0.1" },
  "cache_nodes": [{ "name": "node-0", "address": "10.0.0.5:3390", "available": true, "leaving": false,
                    "settled": true, "bytes": 1048576, "max_bytes": 1073741824 }],
  "server_groups": [{
    "name": "shop", "protocol": "mysql", "suspended": false, "primary": "10.0.0.1:3306",
    "servers": [{ "address": "10.0.0.1:3306", "up": true, "role": "primary", "lag_ms": 0 }],
    "changes": { "enabled": true, "followed": true }, "rules": { "version": 17 }
  }],
  "problems": [{ "code": "ServerUnreachable", "severity": "warning", "server_group": "shop",
                 "since": "2027-01-02T10:04:00Z", "message": "10.0.0.2:3306: connection refused" }]
}
```

- `name` is the setting `name`, or `--name`; by default that of the host. `node` is different after each start.
- `settled` of a cache node: it has handed over everything that belongs to others since the last one came. Then another can be stopped without losing results.
- `role` of a server: `primary`, `replica` (gets reads), or `not used`.
- `connections.active` runs a query now.

**Problems** are `error` if clients get errors because of them, otherwise `warning`. Their codes keep their meaning:

| Code | |
|---|---|
| `NoPrimary` | no server of the group can take writes, or several say they can |
| `ServerUnreachable` | a server does not answer. Without a monitor, it is known only after somebody has tried to connect |
| `MonitorLoginFailed` | the server answers, but the account of `[monitor]` cannot log in or may not ask |
| `ChangesNotFollowed` | changes in the database are not known: results end after `fallback_ttl` |
| `ChangesLoginFailed` | the same, because the account of `[invalidation]` cannot log in |
| `FoundationDBUnavailable` | rules, limits and the list of cache nodes stay as they are |
| `CacheNodeUnavailable` | a cache node does not answer. It is forgotten after a minute |
| `NoCacheNodes` | FoundationDB is configured, but there is no cache node, so results are not shared |
| `ConfigInvalid` | the changed configuration is not used |
| `GroupInvalid` | with [`skip_invalid_groups`](#one-tenants-mistake): the settings of this server group are not used. `error` if it does not run, `warning` if it goes on with those it had |
| `RestartNeeded` | settings have changed that only count at the start |
| `SecretUnreadable` | a file with a password or token cannot be read; its last content is in use |
| `CertificateExpiring` | less than 14 days, or a sixth of its time, whichever is shorter. `error` when it is over |
| `MemoryShort` | the process is close to [`memory.limit`](#memory-in-a-container), and does less because of it. `error` if it refuses connections |
| `OtherWireVersion` | a cache node has another version of the protocol, and this proxy does not use it |

`/metrics` has `funcache_problems` with a line for each code, also at 0, and `funcache_certificate_expires_seconds` for each file.

`load`, and the metric `funcache_load`, say how full the process is, from 0 to 1: the larger of its processor time as a part of what the container may use, over 5 seconds, and its connections as a part of `max_connections`. It is meant for adding and removing proxies automatically. Memory is not in it: a cache that is full does its work.

## Logs

The log goes to the standard error output, as text for people. With the environment variable `FUNCACHE_LOG_FORMAT=json`, each line is an object:

```json
{"connection":2147483702,"level":"warn","message":"db1:3306: connecting: Connection refused (os error 111)","module":"funcache::mysql::session","server":"db1:3306","server_group":"shop","time":"2027-01-01T22:10:05.125Z","user":"web"}
```

`time`, `level` (`error`, `warn`, `info`, `debug`, `trace`), `message` and `module` are always there. `server_group`, `user`, `server` (of the database), `cache_node` and `connection` are there where they apply. `connection` is the number that the client sees, in MySQL as `CONNECTION_ID()` of its handshake. Programs should not read `message`: its text may change with each release. For what is wrong now, ask for the [state](#state-for-programs) instead.

**More or less of it:** `FUNCACHE_LOG=warn`, or for example `info,funcache::topology=debug` to see more of one part; `info` by default. While FunCache runs, until the next restart:

```sh
funcache log                       # what it is now
funcache log info,funcache=debug   # or: PATCH /v1/log {"filter": "info,funcache=debug"}
```

**From `info` up, no values of queries are in the log.** With `debug` and `trace` they can be.

## TLS for the admin interface and FoundationDB

**Admin interface.** Without TLS, tokens cross the network as they are. Give it a certificate:

```toml
[admin]
listen = "0.0.0.0:3380"
token_file = "/run/secrets/funcache/token"

[admin.tls]
cert = "/etc/funcache/tls/tls.crt"
key = "/etc/funcache/tls/tls.key"
```

```sh
funcache --admin https://funcache-0.example.com:3380 --ca /etc/funcache/tls/ca.crt status
```

Everything on this port has TLS then: `/v1`, `/metrics` and `/mcp`. The commands always check the certificate, against `--ca` (`FUNCACHE_CA`) or, without it, against the authorities that the system trusts. The name in the address must be in the certificate. `FUNCACHE_ADMIN` and `FUNCACHE_TOKEN` are the same as `--admin` and `--token`.

**Health checks and their metrics:** `[health.tls]` has the same two settings. The checks have TLS then as well. In Kubernetes, say `scheme: HTTPS` in the probes; it does not check the certificate.

Changed certificates are used within about 2 seconds. They can be the same files as in `[tls]`, which is for the clients of the database.

**FoundationDB.** Whoever can read it can read all shared results and change the rules, so this is the connection that matters most. Its client library does TLS by itself, in FunCache and in cache nodes, with environment variables:

| | |
|---|---|
| `FDB_TLS_CERTIFICATE_FILE`, `FDB_TLS_KEY_FILE` | certificate and key of FunCache; FoundationDB wants one from each client |
| `FDB_TLS_CA_FILE` | who must have signed the certificate of the servers |
| `FDB_TLS_VERIFY_PEERS` | what else must be true for it, such as `Check.Valid=1,S.CN=fdb.example.com`. [The form](https://apple.github.io/foundationdb/tls.html#peer-verification) |

The addresses in the cluster file end with `:tls`, as in `name:id@10.0.0.5:4500:tls`. Without that, the library connects without TLS, whatever the variables say. FoundationDB checks no host names, only who signed: use an authority that signs for this cluster only, or `FDB_TLS_VERIFY_PEERS`.

If something is wrong with the certificates, it looks as if FoundationDB were away: `foundationdb.available` in `funcache status` is `false`. The library says more in its own log, if the environment variable `FDB_NETWORK_OPTION_TRACE_ENABLE` has a directory. It looks for changed certificates only now and then, by default every 12 hours. So renew them days before they end; `funcache_certificate_expires_seconds` has this certificate as well. Tested with FoundationDB 7.4.8 and 8.0.1.

## Memory in a container

A container that uses more memory than its limit is killed, with all connections. `local_size` alone does not prevent that, since large results on their way and connections come on top. So tell FunCache the limit:

```toml
[memory]
limit = "auto"        # that of the container, or a size such as "512MB"

[cache]
local_size = "60%"    # of the limit
```

Without `memory.limit`, nothing changes. `"auto"` finds the limits of Docker, Kubernetes and systemd (`MemoryMax`), also if one is set for the whole pod. FunCache looks 10 to 50 times per second how much counts for the limit, including what the system needs for connections, and the closer it gets, the more it does:

| In use | What FunCache does |
|---|---|
| 80% | caches get smaller, and grow again later |
| 88% | no refreshes ahead of time, and no [mirroring](mirroring.md) |
| 92% | large results go to clients without being collected for the cache. Queries that need the database wait until it is less, at most a second, but not in transactions |
| 95% | new connections are refused, as with `max_connections`. Open ones go on |

The system also holds data for connections: results that have arrived and clients have not read yet. With `memory.limit`, this is at most a sixteenth of the limit in each direction if all connections are busy, but never less than 64 KB for one.

Each step is in the log, and from 88%, or when caches have less than half of their size, `MemoryShort` is in [`/v1/state`](#state-for-programs). `funcache_memory_bytes` has `limit` and `counted`, which is what counts for it.

`cache.local_size` and `node.size` can be a percentage: of `memory.limit`, or without it, of the limit of the container, or the memory of the machine. This is worked out at the start and when the configuration is read again.

**Which limit for the container?** The program needs about 15 MB, and a client that also has a connection to the server 30 KB, with what the system needs for it. TLS adds 15 KB on each side. (1 January 2027, MySQL, 500 connections.) Results on their way need more, the larger they are. With `memory.limit`, `local_size` is an upper limit that is not always reached, so the limit does not need to be exact:

| `local_size` or `node.size` | Connections | Limit of the container, at least |
|---|---|---|
| 64 MB | 1,000 | 192 MB |
| 256 MB | 2,000 | 512 MB |
| 1 GB | 10,000 | 2 GB |
| 4 GB | 10,000 | 6 GB |

With these, caches keep their whole size while all connections are open and use TLS on both sides. Tested with the second line: 2,000 connections, half of them with TLS, that read results of 1 KB to 8 MB, some of them slowly, for an hour.

If the container has a limit for processors, FunCache has as many `threads` as that, unless you set another number.

## The cluster file of FoundationDB

The client library writes into `fdb.cluster` when the coordinators change. If the file is mounted from elsewhere, or is read-only, give FunCache a directory for a copy, one for each process:

```toml
[fdb]
cluster_file = "/etc/fdb/fdb.cluster"
state_dir = "/var/lib/funcache"
```

The copy is made when there is none, and again when the given file has changed since the last time; FunCache looks every 10 seconds. Otherwise the copy stays, because it may know newer coordinators than the original.

## The container image

Each release from 27.1.2 on has an image for x86-64 and ARM:

```sh
docker run -p 3307:3307 -v ./funcache.toml:/etc/funcache.toml:ro ghcr.io/percona-lab/funcache:27.1.3 serve -c /etc/funcache.toml
```

To build it yourself, use the `Dockerfile` in the repository: `docker build -t funcache --build-arg TREE=$(git rev-parse 'HEAD^{tree}') .`

**To try what is not released yet:** each commit on `main` whose tests passed has an image for both kinds of processors, `ghcr.io/percona-lab/funcache:main-` and the first 12 characters of the commit. These are for development. `funcache --version` ends with `-dev` there, and there is no `latest`, so that nobody gets one by accident.

The same image runs the proxy (`serve`), a cache node (`node`) and the commands, and has the client library of FoundationDB 8.0 ([for 7.4](shared-cache.md#which-version-of-foundationdb)). It works as any user without rights, with a read-only root file system: only `fdb.state_dir`, `policy.file` and Unix sockets, if you use them, need a place to write to.
