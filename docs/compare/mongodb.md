# MongoDB: FunCache and BSONic

[How these pages were made](index.md#how-to-read-these-pages). FunCache is ours, and experimental.

MongoDB itself "[does not cache the query results](https://www.mongodb.com/docs/manual/faq/fundamentals/)". We found one other proxy that does, [BSONic](https://github.com/7erry/BSONic), also a young project. Libraries for single languages and proxies for other purposes are listed [here](../design-mongodb.md#what-exists).

## Features

🟢 does most, 🔻 does least, in our judgement; unmarked where it is a matter of taste or the difference is small. "–": not found in the documentation.

Where it says "tested", we tried it with BSONic 0.6.3 and MongoDB 8.3.18; the rest is from its documentation.

| | FunCache 27.1 | BSONic 0.6.3 |
|---|---|---|
| **[License](index.md#licenses)** | **Open source:** [Apache 2.0](https://github.com/Percona-Lab/FunCache/blob/main/LICENSE) | **Open source:** [Apache 2.0](https://github.com/7erry/BSONic/blob/main/LICENSE) |
| **What to cache** | 🟢 comment in the query, pattern, collection, user | every `find` |
| **Results end** | 🟢 after a time, or [when data changes](../mongodb.md#following-changes), from change streams | with a write to the collection through the proxy; no time to live |
| **Changes made elsewhere** | 🟢 seen, usually within 25 ms | 🔻 not seen: the old document was still there 5 s later (tested) |
| **Queries by `_id`** | 🟢 end only when their documents change | end with any write to the collection |
| **Commands that it caches** | 🟢 `find`, `aggregate`, `count`, `distinct` | `find` |
| **Other commands** | 🟢 pass through | 🔻 only those that it knows. `aggregate`, `count`, `distinct`, `findAndModify`, `createIndexes` and `listCollections` were refused (tested) |
| **Transactions, sessions** | 🟢 pass through; a session sees its own writes | 🔻 not supported |
| **Large results** | 🟢 in parts, as MongoDB sends them | in one piece; no `getMore` |
| **Collation in a query** | 🟢 respected | 🔻 ignored: one document instead of two (tested) |
| **Many clients miss the same result** | 🟢 one query, the others wait; also across proxies | – |
| **Refresh before a result expires** | yes, popular ones first | nothing expires |
| **Several proxies share results** | 🟢 yes, [cache nodes](../shared-cache.md) | – |
| **Users** | 🟢 each logs in to MongoDB; separate results, shared in groups that you define | 🔻 all clients use the account in the configuration |
| **Cache size for each tenant** | 🟢 [yes](../tenants.md), in local memory and in the shared cache | – |
| **Work and load for each tenant** | 🟢 [yes](../tenants.md): cache work per second, queries, run time and connections, over all proxies | – |
| **Replica sets** | 🟢 follows the primary; own port for reads from secondaries | 🔻 – |
| **Sharded clusters** | 🟢 yes | 🔻 – |
| **Block or limit queries** | 🟢 yes, [by pattern](../query-rules.md), user, group | – |
| **Also** | [mirrors](../mirroring.md#mongodb) queries to a second server; MCP server for AI assistants; MySQL, MariaDB and PostgreSQL | a server with the protocol of Redis |
| **Maturity** | experimental | experimental |

## Performance

Finding one of 50,000 documents by `_id`, all of them cached. Documents of about 1 KB, of different sizes. MongoDB, each proxy and the client ran on one virtual machine with 8 CPUs; each proxy had 4 of them. Medians of three runs of 5 seconds, January 1, 2027. [Hardware, system and versions](#environment)

🟢 best, 🔻 worst in the row, where the difference is more than 10%.

<!-- table mongodb -->
| | without a proxy | FunCache | BSONic |
|---|--:|--:|--:|
| 1 client: requests per second | 🔻 7,300 | 🟢 8,890 | 🟢 9,240 |
| 1 client: median | 🔻 122 µs | 🟢 99 µs | 🟢 98 µs |
| 1 client: slowest 1% | 🔻 368 µs | 🟢 339 µs | 🟢 311 µs |
| 32 clients: requests per second | 🔻 30,900 | 🟢 44,400 | 🟢 39,900 |
| 32 clients: median | 🔻 550 µs | 435 µs | 🟢 350 µs |
| 32 clients: slowest 1% | 🔻 7,600 µs | 🟢 5,230 µs | 🔻 7,070 µs |
| Memory of the proxy with all 50,000 results | | 🟢 82 MB | 🔻 108 MB |
<!-- end -->

![32 clients: requests per second, median, slowest 1%](mongodb-speed.svg)

MongoDB is fast at this query when the data is in its memory, so a cache in front of it wins little time. It wins more with queries that take longer, and with a database on another machine. Here the two proxies take the same time for a single client; the rest of the way through the driver costs more
than the cache. With 32 clients, BSONic has the better median, and FunCache the higher throughput and fewer slow answers.

**Settings:** FunCache with its defaults and the comment `sqlcache: ttl=1h`. BSONic with its defaults, but without saving to disk.

### Environment

| | |
|---|---|
| **Machine** | Akamai (Linode) `g6-dedicated-8` in us-southeast: a virtual machine (KVM) with 8 dedicated CPUs and 16 GB of memory |
| **Processor** | AMD EPYC 7713, 8 virtual CPUs with one thread each, one NUMA node. The host and its caches are shared with other customers |
| **System** | Ubuntu 26.04.1 LTS, Linux 7.0.0-48-generic, glibc 2.43 |
| **Kernel settings** | as installed: transparent huge pages `madvise`, swappiness 60, 496 MB of swap |
| **Also running** | MySQL, Docker and FoundationDB for development, not used by the tests |
| **When** | January 1, 2027 |
| **Containers** | Docker 29.1.3. MongoDB and each proxy in a container of its own on a bridge network; each proxy limited to 4 CPUs and 2 GB. The client ran outside, on the same machine |
| **Client** | a program in Go with the MongoDB driver 2.3.0, without TLS |
| **Versions** | MongoDB 8.3.18, a single server. FunCache: development build of 27.1.1, in an Ubuntu 26.04 container. BSONic 0.6.3, the image of its maker |
