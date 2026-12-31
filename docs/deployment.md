# Where to run FunCache

- [On each application server, with a shared tier](#on-each-application-server): the fastest, and what we recommend for more than one application server
- [On one application server, without FoundationDB](#one-application-server)
- [A few central proxies](#central-proxies)

All of them use the same program and settings. You can start with one and change later.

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
  database      FoundationDB: results of expensive queries, and who is running them
```

- **Fast queries** are answered from memory on the same machine. If they are not there, the database is asked: going to a shared cache first would take longer than it saves.
- **Expensive queries** are looked up in FoundationDB. If another application server has the result, it is taken from there. If another one is running the query, this one waits for its result instead of running it again.

**Nobody has to say which queries are expensive.** FunCache measures how long each kind of query takes, how long a lookup in FoundationDB takes from here, and how often it finds something
([the rules](design.md#when-the-shared-cache-is-asked)). If the database gets slower, more queries qualify by themselves.

### What to expect

Four application servers with 6 connections each, 5% of the queries expensive (about 70 ms), a TTL of 4 s, a simulated network with a round trip of 0.5 ms. During 8 s:

| | Fast queries run by the database | Expensive queries run by the database |
|---|---|---|
| each FunCache alone | 2,575 | 169 |
| **with FoundationDB, default** | 2,432 | **40** |
| everything shared (`share = "always"`) | 1,063 | 40 |

40 is the least possible here: 20 different queries, each once per TTL for all servers together. The median answer took 0.07 ms in all three, since most come from local memory (0.08 ms with TCP on the same machine). Each FunCache used 34 MB with few results in it.
One run, everything on one machine; `tests/deployment/app_servers.py` repeats it.

`share = "always"` takes more small queries off the database, but each of those waits for FoundationDB first. It is worth trying if the database is short of CPU.

### Set it up

**1. FoundationDB**, three or more machines for a cluster that survives the loss of one. [Its documentation](https://apple.github.io/foundationdb/administration.html) says how. Results can be made again, so this
cluster needs less than a database would: the memory storage engine is enough. Rules live there too; to keep those on a safer cluster, name another one for the results in `fdb.cache_cluster_file`.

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

- **`cache.local_size`**: room for what this server needs again and again, often 64 to 512 MB. All processes of the application on the machine share it. `funcache report` says how many queries went to the database only because their result had been evicted; if these are many, give it more.
- **`fdb.max_size`** counts for all servers together.

### When something fails

| | What happens |
|---|---|
| FoundationDB does not answer | Queries go on with the local cache and the database. At first some expensive ones wait for `fdb.timeout` (0.5 s); then it is left out until it is back. In the test above no query failed |
| FunCache is started while FoundationDB is away | It passes everything on and caches nothing, because the rules may forbid it. Once they can be read, caching starts |
| FunCache stops | Connections of this application server end. systemd starts it again within a second. The other servers notice nothing |
| An application server is added | Its local cache is empty, but expensive queries are in the shared one already |

### Good to know

- **Following changes** ([invalidation](invalidation.md)) works with any number of servers: one FunCache reads the log and tells the others through FoundationDB.
- **Limits** of connections, request units and database load count over all servers.
- **Refreshes** of popular results: expensive ones are refreshed by one server for all, cheap ones by each server that uses them.
- **Each FunCache looks after the database servers itself**: with `[monitor]`, that is one connection per application server and database server, and a few cheap queries per second.
- **Everybody who can reach FoundationDB can read all results in it**: it has no users. Allow the port only between these machines. FoundationDB also has TLS with certificates; we have not tested it with FunCache.
- **Many different applications?** Give each a server group or a `fdb.prefix` of its own, so that rules and results do not mix.

## One application server

Leave out `[fdb]`. Each query runs once at a time on this machine anyway, and rules are in a file (`policy.file`). With several application servers this works too, but each one runs the
expensive queries by itself.

## Central proxies

Some FunCache servers behind a load balancer, for all applications. Choose this if you cannot install anything on the application servers, as with functions in the cloud, or if there are hundreds of small ones whose local caches would hold little.

- Each answer takes a trip over the network, so it gains less for queries that are fast anyway.
- One local cache serves many application servers, so it finds more, and FoundationDB matters less. With two or more proxies it still keeps them from running the same query.
- Use TLS between the application and FunCache, and see [how many connections one takes](connections.md).

Both can be combined: with the same FoundationDB cluster and prefix, they share rules and expensive results.
