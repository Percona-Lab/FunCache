# The shared cache: cache nodes

Every FunCache answers popular queries from its own memory. Behind that, all of them can share results in the memory of *cache nodes*, so that an expensive query runs once and not once per proxy.

- [How it works](#how-it-works)
- [Set it up](#set-it-up)
- [Adding, removing and losing nodes](#adding-removing-and-losing-nodes)
- [Measurements](#measurements)
- [Good to know](#good-to-know)

A cache node is the same program with another command, `funcache node`. A proxy can be one too, if its configuration has the section `[node]`.

```
 proxy 1      proxy 2      proxy 3            each has a local cache of its own
    │  \    /    │    \   /   │
    │    \/      │     \/     │               each result is on one node: every proxy
    ▼   /  \     ▼    /  \    ▼               works out by itself on which
 cache node A   cache node B   cache node C   results, only in memory

 FoundationDB (small, with copies)            the list of nodes, rules, flushes, limits, changes of tables
```

FoundationDB holds what all must agree on, and no results. It is little data, so it can keep several copies.

## How it works

**Which node has a result?** A calculation from its key and the list of nodes and their sizes (rendezvous hashing): the same in every proxy, so nobody has to be asked. A node of twice the size gets twice as many results. When a node comes or goes,
only the results that belong to it move, and the others stay where they are.

**A lookup is one round trip.** The node answers in one of three ways:

| | |
|---|---|
| The result is there | it comes with the answer |
| It is not there | this proxy gets the right to run the query, and stores the result afterwards |
| Another proxy is running the query | this one waits, and gets the result as soon as it is stored |

So there is no duplication: each result has one place, and that place also decides who runs the query. If the proxy that has this right ends or loses its connection, the right goes to one of those waiting.

**A result must still be valid.** Which tables have changed or were flushed is known through FoundationDB, and the proxy checks it for every result that it gets, wherever from.

**When its memory is full, each node removes what saves the least time**: results that are [cheap to make again, large, or seldom used](design.md#what-leaves-when-memory-is-full). Results are compressed with LZ4 and never written to disk.

**Not every query asks.** For those that the database answers faster than a cache node would help, [the shared cache is left out](design.md#when-the-shared-cache-is-asked).

## Set it up

For three machines, which can be the application servers if they have memory to spare:

**1. FoundationDB** on all three, so that it goes on without any one of them ([documentation](https://apple.github.io/foundationdb/administration.html)):

```sh
fdbcli --exec "configure new double ssd"
fdbcli --exec "coordinators auto"
```

Each member needs about 4 GB of memory by default. We have tested with less: `-m 2GiB --cache-memory 256MiB`. A single FoundationDB server works too. Without it, all go on with the nodes and rules they know, but [nothing new can be agreed on](#when-foundationdb-is-away).
This keeps two copies of the rules and the list of nodes. [More are possible](#more-copies-in-foundationdb).

**2. A cache node** on each. Ready to copy: [node.toml](../contrib/cache-node/node.toml) and [funcache-node.service](../contrib/cache-node/funcache-node.service) for systemd.

```toml
[fdb]
cluster_file = "/etc/foundationdb/fdb.cluster"

[node]
listen = "10.0.0.5:3390"      # an address that all proxies reach; or set `address` as well
size = "8GB"
```

```sh
funcache node -c /etc/funcache/node.toml
```

**3. The proxies** need only the section `[fdb]` with the same `cluster_file` and `prefix`. They find the nodes by themselves, also those that are added later. `funcache status` lists them:

```sh
funcache status | jq .shared_cache.nodes
```

**Without a cache node, nothing is shared** except rules and limits, and each proxy uses its local cache only.

### Which version of FoundationDB

**8.0.1 for a new cluster.** 7.4.8 works as well; our tests run with both. FunCache is the same for both, but the client library beside it must have the same version as the servers, up to the second number: a library 7.4 does not connect to servers with 8.0, nor the other way round.
[The container image](running.md#the-container-image) has the library 8.0.1; for servers with 7.4, build it with `--build-arg FDB=7.4.8`.

**To upgrade FoundationDB** from 7.4 to 8.0, clients can have both libraries: put the other one into a directory, and its path into the environment variable `FDB_NETWORK_OPTION_EXTERNAL_CLIENT_DIRECTORY` of FunCache. Take it out again after the upgrade.
With two libraries, 7.4.8 and 8.0.1 have a [fault](https://github.com/apple/foundationdb/pull/14338): if the cluster file has a coordinator whose host name does not exist any more, they may never connect. In our test with three such names, 8.0.1 did not connect in any of 8 attempts, and 7.4.8 in 4 of 8; 8.0.1 alone always did. The fix is in 7.4.11, and will be in the release after 8.0.1. With IP addresses for the coordinators, this cannot happen.

### More copies in FoundationDB

How many copies there are is a setting of FoundationDB. FunCache needs no change for it.

| Mode | Copies | Machines | Goes on without |
|---|---|---|---|
| `single` | 1 | 1 | none |
| `double` | 2 | 3 | any one |
| `triple` | 3 | 5 | any two |

We have tested `single` and `double` with FunCache, not `triple`.

For a **new** cluster with three copies, on five machines:

```sh
fdbcli --exec "configure new triple ssd"
fdbcli --exec "coordinators auto"
```

**To change a cluster that is in use**, first add machines until there are five: install FoundationDB on each, copy `fdb.cluster` from a member, and restart the service. Then, without the word `new`, which is for empty clusters only:

```sh
fdbcli --exec "configure triple"
fdbcli --exec "coordinators auto"
fdbcli --exec "status"
```

FoundationDB makes the additional copies while it is running. When it is done, `status` shows `Fault Tolerance - 2 machines` and 5 coordinators. `coordinators auto` is needed: a majority of the coordinators must be there, so with only three
of them the cluster stops when two of their machines are lost. It also changes `fdb.cluster`, so FunCache and the cache nodes must be allowed to write to that file and its directory, or have [a copy of their own](running.md#the-cluster-file-of-foundationdb).

**Two copies are enough for most.** The copies are of rules, limits, usage and the list of nodes. Results are kept once in the cache nodes in any case, and while FoundationDB is away, [proxies and nodes go on](#when-foundationdb-is-away).
Three help if a machine may fail while another one is down for maintenance.

### Settings

| | Default | |
|---|---|---|
| `node.listen` | none | address and port of the node |
| `node.address` | `listen` | how proxies reach it, if different |
| `node.name` | `address` | after a restart with the same name, the node has the same part of the results. Set it if the address can change, as in Kubernetes |
| `node.size` | 1 GB | memory for results. The process takes somewhat more |
| `node.leave_time` | 10 s | how long it may hand over results when it is stopped. What saves the database most time for its size goes first |
| `node.ready_wait` | 60 s | how long [`/readyz`](running.md#health-checks) waits at most until the others have given back what belongs to this node |
| `shared.timeout` | 200 ms | a node that is silent for this long is taken for lost |
| `shared.share` and the others | `auto` | [which queries use the shared cache](design.md#when-the-shared-cache-is-asked) |

Nodes can share one configuration file, and get what differs on the command line: `funcache node -c node.toml --node-name cache-0 --node-address 10.0.0.5:3390`. If two processes have the same name, the one that started last counts.

## Adding, removing and losing nodes

All of this works while queries are running, and no proxy has to be told.

| | What happens | What is lost |
|---|---|---|
| **A node is added** | The others hand over what belongs to it now. Until that is done, proxies ask at the old place as well, at the same time | nothing |
| **A node is stopped** (SIGTERM, `systemctl stop`) | It takes nothing new, hands everything over to those that stay, and ends | nothing, if `leave_time` is enough and the others have room |
| **A node is killed** | The connections end, and the proxies use the other nodes at once | its part of the results |
| **A machine loses power or its network** | The same after `shared.timeout`. Queries that asked it just then wait that long, once | its part of the results |
| **It comes back** | It gets its part of the keys again | |

**With n nodes of the same size, losing one costs 1/n of the shared results.** Those queries run once more, and the local caches still have the most popular results. We chose this instead of keeping every result twice, because
two copies would halve the memory and double the writes, for something that can be made again.

To change the size of a node, restart it with the new `size`: it hands over its results, and gets back the part that belongs to its new size.

### When FoundationDB is away

Cache nodes and proxies go on with the list they have. Results are stored and found as before, and a lost node is still noticed. What needs agreement waits until it is back: new nodes, new rules and flushes. If [changes are followed](invalidation.md), results can then only be used
for `fallback_ttl`, since nobody knows what has changed. Limits are applied by each proxy alone.

## Measurements

All on one machine with 8 CPUs, MySQL 8.4, simulated networks. The scripts are in `tests/deployment/`.

**One of three machines lost** (`three_machines.py`), each with a cache node and one member of a FoundationDB cluster with two copies; 2,000 results, 8 clients that never pause:

| Lost | Results that had to be made again | Longest answer in the 14 s | Failed queries |
|---|---|---|---|
| machine 1 | 656 (33%) | 19 ms | 0 of 134,085 |
| machine 2 | 662 (33%) | 18 ms | 0 of 136,839 |
| machine 3 | 674 (34%) | 27 ms | 0 of 137,058 |

Rules could be changed all the time and reached the other proxy within 20 ms.

**Nodes that come and go all the time** (`nodes.py`): 3 proxies that follow the changes in MySQL, 24 clients, 2 to 6 nodes of different sizes, and an event every one or two seconds for 45 s. Half of the queries ask a table that never changes, so without losses each of its
3,000 results is made once. Every answer is checked: is it the right row, undamaged, and not older than a change that all proxies must know?

| Events | Answers | Wrong or failed | Runs per result | 99.9% of answers within | Longest |
|---|---|---|---|---|---|
| none | 231,716 | 0 | 1.00 | 2.6 ms | 70 ms |
| 15 nodes added, 14 stopped | 234,878 | 0 | 1.05 | 3.4 ms | 62 ms |
| 12 killed, 14 added or started again | 234,050 | 0 | 2.39 | 4.0 ms | 59 ms |
| 15 frozen, as if the network was cut, and 13 back | 221,012 | 0 | 2.64 | 201 ms | 204 ms |
| everything mixed, 32 events | 229,990 | 0 | 2.65 | 5.6 ms | 202 ms |
| the same, 25 events | 226,954 | 0 | 2.69 | 6.2 ms | 202 ms |
| the same, 27 events | 232,092 | 0 | 2.51 | 6.1 ms | 271 ms |

**Compared with results in FoundationDB**, as FunCache kept them before (one server, memory engine). Round trip 0.5 ms, results of 1 KB (median) to 50 KB, averages of 3 rounds:

| | FoundationDB | 1 cache node | 3 cache nodes |
|---|---|---|---|
| found, 1 client | 0.75 ms | 0.67 ms | 0.70 ms |
| found, 16 clients | 1.06 ms; 15,600/s | 0.77 ms; 21,200/s | 0.78 ms; 20,600/s |
| found, 64 clients | 1.58 ms; 39,400/s | 1.08 ms; 57,600/s | 1.25 ms; 50,100/s |
| not found, then stored, 1 client | 1.47 ms | 1.33 ms | 1.35 ms |
| not found, then stored, 16 clients | 2.46 ms; 6,300/s | 1.77 ms; 9,000/s | 1.84 ms; 8,600/s |
| the same new query on 2 proxies at the same moment: runs per result | 0.99 to 1.97 | 0.99 | 1.00 |

All parts share the 8 CPUs, so three nodes are not faster than one here. More nodes are for more memory and to lose less at once.

These measurements and their description were made by an AI assistant and only spot-checked by people. They may contain mistakes; the scripts let you repeat them.

## Good to know

- **Security.** Results travel with TLS 1.3. The certificate of a node and a secret that every proxy must present are in FoundationDB, so there is nothing to set up, but **who can read FoundationDB can read the results**. Allow its port and that of the nodes only between these machines, and [use TLS](running.md#tls-for-the-admin-interface-and-foundationdb) where others share the network.
- **Memory only.** If all nodes stop at the same time, the shared results are gone. Restart them one after the other, and none are lost.
- **`node.leave_time`** has to be enough to send the whole memory: 8 GB in 10 s takes a network of 10 Gbit/s. systemd must wait at least as long (`TimeoutStopSec`), see [stopping](running.md#stopping-without-failed-transactions).
- **Clocks** of the machines must be synchronized. A difference changes the age of results by the same amount.
- **Upgrades:** nodes and proxies must understand each other. If a new version changes the protocol, the release says so; then a proxy uses only the nodes of its version.
- **Each server group** has results of its own on the same nodes, and [limits of space](server-groups.md#space) hold over all of them.
- Not tested: more than 6 nodes, nodes larger than 1 GB, and real networks with several data centers.
