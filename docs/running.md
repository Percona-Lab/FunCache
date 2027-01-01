# Starting, stopping, and containers

How to run FunCache where something else starts and stops it: Kubernetes, Docker, Nomad, systemd, a script. Everything here is off by default, and nothing depends on a particular one of them.

| You want | Setting |
|---|---|
| to know whether a process works, and whether clients should come to it | [`[health]`](#health-checks) |
| to replace a proxy without failed transactions | [`[shutdown]`](#stopping-without-failed-transactions) |
| passwords that are not in the configuration, and can change | [`..._file`](#passwords-and-tokens-from-files) |
| a cluster file of FoundationDB that cannot be written to | [`fdb.state_dir`](#the-cluster-file-of-foundationdb) |
| a container | [the image](#the-container-image) |

For Kubernetes, an [operator](https://github.com/Percona-Lab/FunCache-Operator) is being designed.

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

A proxy starts while its database or FoundationDB is away, and serves what it can. A cache node waits until FoundationDB answers, and a proxy with a `[node]` section serves its clients meanwhile. With `[health]`, both also wait for a cluster file that is not there yet. Names are looked up again for each new connection, so a server may come back with another address.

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

## The cluster file of FoundationDB

The client library writes into `fdb.cluster` when the coordinators change. If the file is mounted from elsewhere, or is read-only, give FunCache a directory for a copy, one for each process:

```toml
[fdb]
cluster_file = "/etc/fdb/fdb.cluster"
state_dir = "/var/lib/funcache"
```

The copy is made when there is none, and again when the given file has changed since the last time; FunCache looks every 10 seconds. Otherwise the copy stays, because it may know newer coordinators than the original.

## The container image

The repository has a `Dockerfile`, for x86-64 and ARM:

```sh
docker build -t funcache --build-arg TREE=$(git rev-parse 'HEAD^{tree}') .
docker run -p 3307:3307 -v ./funcache.toml:/etc/funcache.toml:ro funcache serve -c /etc/funcache.toml
```

**To try what is not released yet:** each commit on `main` whose tests passed has an image for both kinds of processors, `ghcr.io/percona-lab/funcache:main-` and the first 12 characters of the commit. These are for development. `funcache --version` ends with `-dev` there, and there is no `latest`, so that nobody gets one by accident.

The same image runs the proxy (`serve`), a cache node (`node`) and the commands, and has the client library of FoundationDB 8.0 ([for 7.4](shared-cache.md#which-version-of-foundationdb)). It works as any user without rights, with a read-only root file system: only `fdb.state_dir`, `policy.file` and Unix sockets, if you use them, need a place to write to.
