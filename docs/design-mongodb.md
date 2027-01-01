# MongoDB: design

> **January 2027.** Steps 1 to 6 [below](#order-of-work) work ([how to use it](mongodb.md)) and have tests with a single server, a replica set and a sharded cluster; step 7 is under way. The tests also run with MongoDB 7.0 and Percona Server for MongoDB 8.0. What was measured is marked as such: MongoDB 8.3.18 on one machine. Written with an AI assistant; it may
> contain mistakes.

The aim is the same as for [MySQL](design.md) and [PostgreSQL](postgresql.md): a transparent proxy that does not change what an application sees, knows no passwords, caches only what it has been told to, and ends results when their data
changes. In front of a single server, a replica set, or a sharded cluster.

## What exists

From their documentation, January 2027. Of these products we have tested only BSONic: [comparison](compare/mongodb.md).

**Caches**

| | What it does | What it leaves open |
|---|---|---|
| MongoDB itself | "[does not cache the query results](https://www.mongodb.com/docs/manual/faq/fundamentals/)", only data blocks and query plans | |
| [client-query-cache](https://github.com/alessio-locatelli/client-query-cache) | library for PyMongo; **ends results with change streams**, also for changes made elsewhere | Python only, in the process or shared on one machine; no TTL; no cache in sessions; a write ends all results of its collection, except for documents found by `_id` or a unique key |
| [BSONic](https://github.com/7erry/BSONic) | the only other caching proxy that we found, together with a server that speaks the protocol of Redis; 0.6.3, December 2026 | `find` only, without a TTL, until a write to the collection through the proxy; changes made elsewhere are not seen; one account for all clients, which is in its configuration; `aggregate` is not in the list of commands, and `getMore` is not implemented: a result comes in one piece |
| For Mongoose: [speedgoose](https://github.com/arqo123/speedgoose), [ts-cache-mongoose](https://github.com/ilovepixelart/ts-cache-mongoose), [cachegoose](https://github.com/boblauer/cachegoose) | cache in Redis or in the process, with a TTL | one language and a change of the source |
| [redis-oplog](https://github.com/cult-of-coders/redis-oplog) for Meteor | sends the writes of the application through Redis to those who watch a query | Meteor only; writes made elsewhere need extra code |

So we found no proxy that caches and also follows changes from any source.

**Other proxies**

| | What it is for | Of interest here |
|---|---|---|
| [mongobetween](https://github.com/coinbase/mongobetween) (Coinbase) | shares connections: peaks of 30,000 became 2,000 | shows itself as `mongos`; can refuse writes or send clients elsewhere, for migrations; transactions and cursors on several servers are on its list of missing things |
| [Stripe's](https://stripe.dev/blog/how-stripes-document-databases-supported-99.999-uptime-with-zero-downtime-data-migrations), not public | finds the shard, controls access and load, moves data without downtime | applications get only a small set of functions, so that they cannot harm themselves |
| [Envoy](https://www.envoyproxy.io/docs/envoy/latest/configuration/listeners/network_filters/mongo_proxy_filter) | numbers for each command and collection | counts queries **without `_id`**, which go to all shards, and **without a time limit**; documents per answer; the calling function, from a comment. Its page lists only messages of the old protocol |
| [Interceptor](https://studio3t.com/3t-interceptor-proxy/) (Studio 3T), commercial | what people may do | refuses `find` without a limit and `deleteMany({})`; looks at each collection in `$lookup`; masks data |
| [mongoz](https://github.com/yandex/mongoz) (Yandex) | replaces `mongos` | asks another replica when the first takes too long; works on while the config servers are down |
| [dvara](https://github.com/facebookarchive/dvara) (Parse) | shared connections | given up in 2018 |
| [DataSunrise](https://www.datasunrise.com/firewall/mongodb/), commercial | audit and firewall | |

**MongoDB 8.0** and later can [refuse a query shape](https://www.mongodb.com/docs/manual/tutorial/operation-rejection-filters/), and since 9.0 [limit its time](https://www.mongodb.com/docs/manual/reference/command/setQuerySettings/). That is for `find`, `aggregate` and `distinct`, and not for single servers. It does not limit how many run at once.

### What we take from them

1. **Queries for one document, by `_id`, end only with that document.** In SQL we know only the table. Here each event has the `_id` of its document, and finding a document by `_id` is the most usual query. So a busy collection does not empty the cache. The idea is from client-query-cache; it
   needs no extra account, option or setting. Done for changes; still to do for a session's own writes.
2. **The hash of the server beside our number of a pattern** (`queryShapeHash`), so that a query can be found in the slow log, the profiler and `explain`.
3. **What to look out for, in the report:** patterns that read from all shards, have no limit, or return very many documents.
4. **Rules by application.** Drivers say the name of the application (`appName`) when they connect. So "not more than 2 at once from Compass" is possible, which SQL has nothing for.
5. **Rules for a kind of query, and not only for one pattern:** no `find` without filter and limit, no `deleteMany({})`.
6. **`loadBalanced=true`:** with this option, drivers stay on one connection for cursors and transactions. With it, several proxies could be behind a simple load balancer. Otherwise they are in the connection string.

Perhaps later, if somebody needs it: ask a second replica when the first is slow; hold clients back for a moment during a planned change of servers. Not planned: masking and audit.

## What is different from SQL

| | SQL | MongoDB | So FunCache |
|---|---|---|---|
| **Query** | text | a document (BSON) | makes the pattern from the document: names and operators stay, values become `?` |
| **Connections** | a session belongs to one | a driver has a pool, and the next command may use another one; the session is a number, `lsid`, in each command | keeps what belongs to a session by `lsid`, not by connection |
| **Large results** | one response | 101 documents, then `getMore` for the rest, from any connection | keeps all parts, and answers `getMore` itself |
| **Finding servers** | the application names them | the driver asks the first server for the others, and then connects to those **directly, past the proxy** | shows itself as a `mongos`, which has no such list |
| **Every command carries** | nothing | `lsid`, `$clusterTime`, sometimes `maxTimeMS`, different each time | leaves them out of the key, and out of the answer from the cache |
| **Own changes** | same connection | same `lsid`, or for causally consistent sessions a time, `afterClusterTime` | see [below](#a-session-sees-its-own-changes) |
| **Log** | binary log, WAL | change streams: documented, with an account that may read | see [below](#following-changes) |
| **Settings of a session** | change results | do not exist; everything is in the command | the key is simpler |

## Asking for caching

Rules by pattern, user and collection work as for SQL. In a query, the comment that `find`, `aggregate`, `count` and `distinct` take:

```js
db.items.find({ category: 7 }).comment("sqlcache: ttl=30s")
```

The word is the same as for SQL, so that there is one thing to know. The comment is not part of the key.

**Cached:** `find`, `aggregate` without `$out` and `$merge`, `count`, `distinct`. **Never:** anything in a transaction, tailable cursors, `$changeStream`, `$currentOp` and the like, `explain`, read concern `linearizable` and `snapshot`, encrypted queries. **Only if a comment or a rule
for this pattern says so:** `$sample`, `$rand`, `$$NOW`, `$where` and `$function`.

**Collections of a query** are the one that it names, and those in `$lookup`, `$graphLookup` and `$unionWith`, at any depth. Behind a view are others, which FunCache asks the server about.

## Large results

Measured: a `find` with 714 results came as 101 documents and a cursor, then the other 613 with one `getMore`. Most lists of an application are larger than 101 documents, so a cache without this would miss much.

FunCache keeps the parts as the first client fetches them, and stores the result when it has all of them, or as many documents as the query has asked for with `limit`. From the cache, it answers the `find` with a cursor number of its own, and `getMore` from memory, whichever connection it comes from.
Who stops early leaves nothing in the cache. The size of the batches is part of the key.

Clients always get numbers of the proxy, as soon as a result may be stored. Otherwise a part could be fetched past this proxy, and would be missing in the cache without anybody noticing.

## Shown as `mongos`

Measured: a replica set answers the first message of a driver (`hello`) with `hosts`, the addresses of all members, and the driver goes there. So the proxy has to change this answer.

- **As a single server** would be simplest, but drivers then do without retries of writes and refuse transactions.
- **As a `mongos`**, retries, transactions and sessions work, and no other servers are mentioned. Coinbase's proxy does the same. Several proxies can be in the connection string, and the driver spreads its load over them.

Behind it can be any of the three. What the driver says to a `mongos` and a replica set would refuse is taken out on the way. For a single server without replication, FunCache shows a single server.

**Logins** pass through (SCRAM does not depend on the connection), so FunCache needs no passwords. Not possible that way: X.509 certificates of clients, as the server sees the connection of the proxy.

**Compression** is switched off between client and proxy by leaving it out of the answer to `hello`.

## A session sees its own changes

With SQL, FunCache remembers what a connection has written. A driver may send the next query over another connection, so this is not enough here. What can be told from outside:

- the `lsid`: always the same for a session that the application has started. Without one, drivers take any from a list, so two commands of one request may differ.
- the address of the client and the user.

FunCache counts a write for its `lsid` **and** for the same user from the same address. This can end more results than needed, never too few, unless one request of an application is served by two machines.

**Causally consistent sessions** ask with `afterClusterTime` for data that is at least as new as what they have seen. The result in the cache has the time of the server when it was made. If that is older, and a TTL allows it, FunCache looks only at the writes of the session, since otherwise hardly anything
could come from the cache on a busy server.

## Following changes

| | Source | Delay after the answer to the write, measured |
|---|---|---|
| Replica set | change stream for the whole deployment | 0.3 ms (w: majority), 1.3 ms (w: 1); worst 4.5 ms |
| Sharded cluster, change stream as documented | `mongos` puts the events of all shards in order, and waits for a shard that has nothing to say | **5.9 s, worst 10.3 s** with one busy and one idle shard |
| The same with a no-op written to all shards 10 times per second | | 1.1 s, worst 2.2 s |
| Sharded cluster, **one stream for each shard**, through `mongos` | `$_passthroughToShard` | **0.2 ms, worst 0.7 ms** |
| Single server without replication | has no log | writes through the proxy only |

A cache does not need the order between shards, so it takes one stream for each. The option is not documented, so FunCache checks at the start whether it works, and otherwise uses the documented stream. Then it is often not known for more than 5 s whether something has changed, so results are not used, except with a minimum TTL.
To get a log from a single server, make it a replica set with one member.

- **All kinds of changes** were seen, with `showExpandedEvents`: inserts, updates and deletes, also in capped collections; transactions; `$out` (as a rename over the old collection) and `$merge`; indexes, validators, views, `drop`, `dropDatabase`.
- **Time series collections are missing** in the documented stream. With another undocumented option, `showSystemEvents`, their changes appear as those of `system.buckets.NAME`. Same approach: use it if it works, otherwise such results have only their TTL.
- **Events come when most members have the change**, while reads see it at once. So a result can be up to that much too old, as it is with a replica. It cannot be wrong for longer: the position is taken before the query starts.
- **After a change of the primary** writes can be undone that results have seen, without an event. So a new term counts as a change of everything.
- **If the place in the log is lost**, the same.
- **Views and `$lookup`** end with the collections behind them.
- **Privileges** that were taken away: change streams leave out the `admin` database. So FunCache asks for all users and roles every 5 seconds, and compares.

## Servers

- **Replica set:** primary and secondaries from `hello`, as drivers do it. Reads from secondaries through the port for reads, as with SQL. `$readPreference` of the client is passed on, but does not choose the server.
- **Sharded cluster:** a cursor and a transaction live on one `mongos`. So each proxy uses one, and changes to the next if it does not answer.
- **Versions:** 7.0 and 8.x first, and Percona Server for MongoDB.

## Order of work

1. Protocol, login and passing on, in front of all three forms. Test: the same program with and without the proxy, drivers for Python, Node.js, Java and Go.
2. Cache for `find`, `aggregate`, `count` and `distinct`, with large results, rules and comments, limits, reports.
3. A session's own writes, and the option that writes through the proxy end results.
4. Following changes: replica set, then shards.
5. Roles and failover.
6. Refreshes ahead of time, the shared cache, mirroring.
7. Test suites, latency and memory beside direct connections, documentation, skills.
