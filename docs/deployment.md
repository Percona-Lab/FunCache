# Where to run FunCache

![Two ways to deploy. Left: FunCache with a local cache on each application server, and a shared tier of cache nodes for expensive queries. Right: nothing on the application servers; they connect over the network to servers that each run FunCache and a cache node](assets/deployment-options.svg)

| | Where | Choose it if |
|---|---|---|
| **[Local cache and shared tier](#on-each-application-server)** | FunCache on each application server, cache nodes behind them | you can install something there. The fastest, and what we recommend for more than one application server |
| **[Shared tier only](#central-proxies)** | a few servers, each FunCache and cache node in one | you do not want to install anything on the application servers, or cannot, as with functions in the cloud |
| **[One application server](#one-application-server)** | FunCache on it, without cache nodes and FoundationDB | there is only one |

**You can mix the first two**: applications that need the fastest answers get a local FunCache, and all others connect to the servers of the tier. They share results, rules and limits.

All of them use the same program and settings. You can start with one and change later. Several applications, teams or customers can share one tier, each with limits: [One caching tier for many tenants](tenants.md).

## On each application server

```
 application server 1                    application server 2 ... n
┌──────────────────────────────┐       ┌──────────────────────────────┐
│ application                  │       │ application                  │
│    │ Unix socket             │       │    │ Unix socket             │
│ FunCache                     │       │ FunCache                     │
│   small local cache:         │       │   small local cache:         │
│   all popular results        │       │   all popular results        │
└────┬──────────────┬──────────┘       └────┬──────────────┬──────────┘
     │ misses       │ expensive queries     │              │
     ▼              ▼ only                  ▼              ▼
  database      cache nodes: results of expensive queries, and who is running them
```

- **Fast queries** are answered from memory on the same machine. If they are not there, the database is asked: going to a shared cache first would take longer than it saves.
- **Expensive queries** are looked up on a [cache node](shared-cache.md). If another application server has put the result there, it is taken from it. If another one is running the query, this one waits for its result instead of running it again.

**Nobody has to say which queries are expensive.** FunCache measures how long each kind of query takes, how long a lookup on a cache node takes from here, and how often it finds something
([the rules](design.md#when-the-shared-cache-is-asked)). If the database gets slower, more queries qualify by themselves.

### What to expect

Four application servers with 6 connections each, 5% of the queries expensive (about 70 ms), a TTL of 4 s, a simulated network with a round trip of 0.5 ms. During 8 s:

| | Fast queries run by the database | Expensive queries run by the database |
|---|---|---|
| each FunCache alone | 2,590 | 172 |
| **with a cache node, default** | 2,430 | **40** |
| everything shared (`share = "always"`) | 600 | 40 |

40 is the least possible here: 20 different queries, each once per TTL for all servers together. The median answer took 0.07 ms in all three, since most come from local memory (0.09 ms with TCP on the same machine). Each FunCache used 35 MB with few results in it.
One run, everything on one machine; `tests/deployment/app_servers.py` repeats it.

`share = "always"` takes more small queries off the database, but each of those asks a cache node first. It is worth trying if the database is short of CPU.

### Set it up

**1. Cache nodes and FoundationDB**, on three machines of their own or on some of the application servers: [how to](shared-cache.md#set-it-up). The nodes hold the results, FoundationDB the rules and the list of nodes. With three machines, all goes on without any one of them.

**2. On each application server**: the FoundationDB client library, `/etc/foundationdb/fdb.cluster` (writable for the service, since FoundationDB updates it), and FunCache. Ready to copy:
[funcache.toml](../contrib/app-server/funcache.toml) and [funcache.service](../contrib/app-server/funcache.service) for systemd.

```sh
useradd --system funcache
usermod -aG funcache www-data                  # the user of the application may use the socket
install -Dm755 target/release/funcache /usr/local/bin/funcache
install -Dm640 -g funcache contrib/app-server/funcache.toml /etc/funcache/funcache.toml       # set backend.address
install -Dm644 contrib/app-server/funcache.service /etc/systemd/system/funcache.service
systemctl enable --now funcache
```

The configuration is the same on all servers. Rules are common: set them once, on any server.

**3. The application** connects to the socket, with the same user and password as before:

| | |
|---|---|
| PHP (PDO) | `mysql:unix_socket=/run/funcache/mysql.sock;dbname=shop` |
| Python (PyMySQL, mysqlclient) | `unix_socket="/run/funcache/mysql.sock"` |
| Ruby (mysql2) | `socket: "/run/funcache/mysql.sock"` |
| Node.js (mysql2) | `socketPath: "/run/funcache/mysql.sock"` |
| Go | `user:password@unix(/run/funcache/mysql.sock)/shop` |
| Java (Connector/J) | has no simple way: use TCP, `listen = ["127.0.0.1:3306"]` |
| PostgreSQL (libpq and most others) | the directory as host: `host=/run/funcache port=5432`. The file must be named `.s.PGSQL.5432` |

For the server, the connection comes from the address of the application server, as before. So accounts and grants do not change.

**4. Look whether it works:** `funcache report --since 1h` shows how much came from the local cache, from the shared one, and from a query that another client was running. `funcache explain "SELECT ..."` says whether this query uses the shared cache, and why.

### How large

- **`cache.local_size`**: room for what this server needs again and again, often 64 to 512 MB. It includes [overhead such as fragmentation](design.md#memory); allow about 15 MB and 14 KB per connection on top, and more in a container with a hard limit if large results pass through. All processes of the application on the machine share it. `funcache report` says how many queries went to the database only because their result had been evicted; if these are many, give it more.
- **`node.size`** of all cache nodes together is the room for shared results. They can be [added and removed](shared-cache.md#adding-removing-and-losing-nodes) at any time.

### When something fails

| | What happens |
|---|---|
| A cache node is lost | Its part of the shared results has to be made again; the others go on. A query that asks it at that moment waits for `shared.timeout` (0.2 s) at most. If it was the only node, each FunCache goes on alone until there is one again. In the test above no query failed |
| FoundationDB does not answer | Queries, local caches and cache nodes go on with the rules they know. [What has to wait](shared-cache.md#when-foundationdb-is-away). In the test above no query failed, and none took longer |
| FunCache is started while FoundationDB is away | It passes everything on and caches nothing, because the rules may forbid it. Once they can be read, caching starts |
| FunCache stops | Connections of this application server end. systemd starts it again within a second. The other servers notice nothing |
| An application server is added | Its local cache is empty, but expensive queries are in the shared one already |

### Good to know

- **Following changes** ([invalidation](invalidation.md)) works with any number of servers: one FunCache reads the log and tells the others through FoundationDB.
- **Limits** of connections, request units and database load count over all servers.
- **Refreshes** of popular results: expensive ones are refreshed by one server for all, cheap ones by each server that uses them.
- **Each FunCache looks after the database servers itself**: with `[monitor]`, that is one connection per application server and database server, and a few cheap queries per second.
- **Everybody who can reach FoundationDB can also read all shared results**: it has no users, and the secret of the cache nodes is in it. Allow its port and that of the nodes only between these machines. FoundationDB also has TLS with certificates; we have not tested it with FunCache.
- **Many different applications?** Give each a server group of its own, so that rules and results do not mix, and [limits](tenants.md). With a `fdb.prefix` of its own, it also needs cache nodes of its own.

## One application server

Leave out `[fdb]`. Each query runs once at a time on this machine anyway, and rules are in a file (`policy.file`). With several application servers this works too, but each one runs the
expensive queries by itself.

## Central proxies

The application servers only change the address they connect to. Behind it are a few servers, for example three, and each is a FunCache and a cache node in one process:

```toml
listen = "0.0.0.0:3306"

[backend]
address = "db.internal:3306"

[cache]
local_size = "256MB"                     # what this server answers by itself

[fdb]
cluster_file = "/etc/foundationdb/fdb.cluster"

[node]                                   # this makes it a cache node as well
listen = "10.0.0.5:3390"                 # an address of this machine that the others reach
size = "8GB"                             # its part of the shared cache
```

- **An application can connect to any of them.** A result that one has made is found by the others, and an expensive query runs once for all. Distribute the connections with a load balancer, DNS, or a list of addresses in the driver.
- **Most of the memory should go to `node.size`.** Each shared result is on one node only, while each server keeps its own copy of the popular ones in `local_size`. A small local cache is still worth having: it answers without asking another server.
- **If a server is lost**, its connections end and the clients connect to another one. Its part of the shared results has to be made again. In our test with three such servers, no query through the others failed.
- **Each answer takes a trip over the network**, usually 0.1 to 0.5 ms, where a local FunCache takes about 0.02 ms. So it gains less for queries that are fast anyway.
- **Fast queries are not shared by default**: each server runs them once for its own cache. With `share = "always"` in `[shared]`, they run once for all servers as well. This is worth it more often here than with many local caches, because there are only a few servers.
- **Use TLS** between the application and FunCache, and see [how many connections one takes](connections.md).

Proxies and cache nodes can also run on separate machines: leave out `[node]`, and start the nodes [on their own](shared-cache.md#set-it-up). Choose this if they need to grow independently.

**To add a local cache later** for one application, install FunCache [on its servers](#on-each-application-server) with the same `[fdb]` and, if you use them, the same name of the server group. It finds the nodes by itself.
