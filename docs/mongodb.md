# MongoDB

> **Experimental.** Tested with MongoDB 7.0 and 8.3 and Percona Server for MongoDB 8.0, each as a single server, a replica set and a sharded cluster, and with the drivers for Python, Node.js, Java and Go. [What is missing](#what-is-missing). Why it is built this way: [design](design-mongodb.md). [Beside another caching proxy](compare/mongodb.md). Written with an AI assistant; it may contain mistakes.

FunCache can be in front of a single server, a replica set, or a sharded cluster, and keeps results of `find`, `aggregate`, `count` and `distinct`.

```toml
protocol = "mongodb"
listen = "0.0.0.0:27016"
[backend]
address = "mongo1:27017"      # any member of a replica set, a mongos, or a single server; or a list of them
```

Point the application at it, with the same user and password as before:

```
mongodb://app:...@funcache:27016/shop?authSource=admin
```

Drivers see a `mongos`. That keeps transactions and retries working, and keeps them from going to the other members past the proxy. So leave `replicaSet=` out of the connection string. In front of a single server they see a single server.

## Choose what to cache

Nothing is cached until you say so. With a comment in the query:

```js
db.items.find({ category: 7 }).comment("sqlcache: ttl=30s")
```

Or without a change to the application, by pattern, collection or user:

```sh
funcache queries                                    # patterns, with an ID
funcache set query 5f2c... --ttl 30s
funcache set table shop.items --ttl 1m              # `table` is a collection
```

Rules, limits, reports, refreshes, [cache nodes](shared-cache.md) and the MCP server work as [for SQL](query-rules.md). Results with several parts (`getMore`) are kept when a client has fetched all of them.

The order of the conditions in a filter does not matter: `{a: 1, b: 2}` and `{b: 2, a: 1}` are one pattern and have one result. Go, for example, sends the fields of a `bson.M` in another order each time. For the same reason, use `bson.D` there for stages such as `$group`, where the order does count.

**Never cached:** anything in a transaction, tailable cursors, `$changeStream`, read concern `linearizable` and `snapshot`. With `$rand`, `$sample`, `$$NOW`, `$where` or `$function` only if a comment or a rule for that pattern says so.

## Following changes

With this, results end as soon as their data changes, whoever changes it. It needs a replica set or a sharded cluster, and an account:

```js
use admin
db.createRole({ role: "funcache",
  roles: ["readAnyDatabase", "clusterMonitor"],
  privileges: [
    { resource: { cluster: true }, actions: ["viewUser"] },
    { resource: { db: "", collection: "" }, actions: ["viewRole"] } ] })
db.createUser({ user: "funcache", pwd: passwordPrompt(), roles: ["funcache"] })
```

```toml
[invalidation]
enabled = true
user = "funcache"
password = "..."
```

| | |
|---|---|
| `readAnyDatabase` | to open the change streams, and to see which collections are behind a view. FunCache asks for the `_id` of changed documents, not for their content. But the account can read all data |
| `clusterMonitor` | shards and their primaries |
| `viewUser`, `viewRole` | to notice privileges that a user loses, within 5 seconds. Without them, FunCache says so in its log, and results stay until they end |

It must be a user of the database `admin` with a password (SCRAM-SHA-256).

**What may be cached is your decision.** All of this is about queries that a comment or a rule allows to be cached, also those for one `_id`. A change takes a moment to arrive, and until then others can get the old document. Do not allow it for queries where this matters. Queries with `readConcern: "linearizable"`, and those in transactions, always go to the server.

**Queries for one document stay when others change.** If a filter has `_id: value` or `_id: {$in: [up to 100 values]}`, its result ends only with these documents. All others end with any change in their collections. This is not done for collections with a collation and for capped ones.

**How fast:** from the answer to the write until the old result was gone, in our test with both on one machine: median 13 to 23 ms, and up to 0.2 s, for 26 kinds of changes. While four clients wrote as fast as they could, no result was more than 0.1 s behind.

**When in doubt, results are not used:** if a stream breaks, or a shard gets another primary, everything counts as changed. If nothing has been heard for 5 seconds, only results younger than `fallback_ttl` or a minimum TTL are used.

**Sharded clusters:** there is one stream for each shard, with an option of `mongos` that MongoDB has not documented (`$_passthroughToShard`). If your version does not know it, FunCache takes the documented stream for all shards. There changes came up to 10 s late in our test, so then only results
with a minimum TTL are used, and `funcache status` says why. Changes in time series also need an undocumented option (`showSystemEvents`); without it, results from them last up to `fallback_ttl`.

**A single server has no log.** Make it a replica set with one member (`replication.replSetName`, then `rs.initiate()`), or use

```toml
[invalidation]
writes = true
```

Then results end when a write to their collection passes through FunCache. Writes that take another way are not seen.

## Several proxies behind one address

If clients reach several proxies through one address, such as a Service of Kubernetes or another load balancer, set `loadBalanced=true` in their connection string:

```
mongodb://app:...@funcache.shop.svc:27017/shop?loadBalanced=true
```

The driver then stays on one connection for a result in several parts and for a transaction. This is the option that MongoDB asks for with several `mongos` behind a load balancer, and the reason is the same: the next part of a result is at the proxy that has sent the first. Without it, such results fail now and then with `CursorNotFound`: in our test, 6 to 8 of 24 large cached results with three proxies, and none with the option. FunCache says so in its log when it happens.

Without a load balancer, name all proxies in the connection string instead: `mongodb://proxy1:27017,proxy2:27017/shop`. The driver then spreads its load over them, and the option is not needed.

## Replica sets: failover and secondaries

FunCache finds the other members and the primary by itself. That needs no account: MongoDB tells its role to everybody. The names of the members in the configuration of the replica set must lead to them from the proxy, too; name at least two of them in `backend.address`, so that it can start while one is down.

When another member becomes the primary, sessions go there. In our test, which wrote all the time with `w: "majority"`:

| The primary | Longest pause of writes, through FunCache | Without it, at the same time |
|---|---|---|
| steps down | 1.0 s | less than 0.1 s |
| is killed | 2.1 s | 2.1 s |
| does not answer any more | 13.6 s | 13.6 s |

(Three members on one machine, `electionTimeoutMillis: 2000`; the default is 10000. One run.) No confirmed write was missing, and no result was older than it may be.

**Reading from secondaries** has a port of its own, as the application would otherwise have to choose:

```toml
[reads]
listen = "0.0.0.0:27026"
max_lag = "10s"               # those further behind are not used
```

There, FunCache asks the secondary with the fewest connections, and results still end with their changes. Writes are refused. On the other port everything goes to the primary, also with a read preference of the client.

**Several `mongos`:** put all of them into `backend.address`. FunCache uses one, and the next one when it does not answer: after 0.4 s in our test. With the port for reads, or a read preference of the client, `mongos` reads from secondaries. It does not say how far these are behind. So while FunCache follows
changes, it does not keep such results.

## Refreshes and mirroring

**[Refreshes](../README.md)** ahead of expiry run in connections of the same user that are idle. With an account for them, they no longer need one:

```toml
[prefetch]
user = "refresh"              # a user of the database admin, with a password
password = "..."
```

It reads from the primary, and needs the right to read what is refreshed (`readAnyDatabase`, for example). Do not set it if views show users different documents (`$$USER_ROLES`).

**[Mirroring](mirroring.md#mongodb)** sends copies of the queries to another server, to test a new version with your real load. Off by default.

## What a client sees of its own writes

Always all of them, whatever the TTL. A driver may send the next command over another connection, so FunCache takes the number of the session and, in addition, the user together with the address of the client.

## What is missing

- Results that `mongos` has read from secondaries, while changes are followed.
- Limits per user from `users` in the configuration, X.509 certificates of clients, and compression between client and proxy.
