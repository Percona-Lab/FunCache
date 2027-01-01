# Testing another server with real load: mirroring

FunCache can run the SELECTs of your clients on a second server as well: another version of MySQL, PostgreSQL or MongoDB, a new configuration, other hardware, or a compatible database
such as [FunDB](https://github.com/Percona-Lab/FunDB). Both sides speak the same protocol, that of MySQL, PostgreSQL or MongoDB. That server gets the real queries, at the same time and on many connections, as no replay of a log
that runs one query after the other can do it.

- **It is off** unless you configure a server for it.
- **Clients do not wait for it.** They get their answers from the database or the cache as always. Copies of the queries go to a queue with fixed memory, and
  everything else happens in threads of their own with the lowest priority. If the other server is slow, hangs or is down, queries are dropped and counted.
- **SELECT, BEGIN and COMMIT.** Transactions of clients are transactions there, too, and last as long, so you see what long snapshots cost. Writes are not sent. Let the other server replicate from the primary, so that it has the same data.
- **Results are not compared**, but thrown away. They may differ for good reasons, for example because replication is a moment behind. Errors and run times are kept.

## Set up

On the other server, an account that may only read:

```sql
CREATE USER mirror@'10.0.0.%' IDENTIFIED BY '...';
GRANT SELECT, SHOW VIEW ON shop.* TO mirror@'10.0.0.%';
```

With PostgreSQL, whose `pg_hba.conf` must also let it in to each database that clients use:

```sql
CREATE ROLE mirror LOGIN PASSWORD '...';
GRANT pg_read_all_data TO mirror;     -- before version 14: USAGE on the schemas and SELECT on the tables
```

For MongoDB, in its database `admin`:

```js
db.createUser({user: "mirror", pwd: "...", roles: ["readAnyDatabase"]})
```

In the configuration of the proxy, or in `[group.mirror]` for one of several server groups:

```toml
[mirror]
address = ["test-db1:3306", "test-db2:3306"]    # one server, or the nodes of a cluster
user = "mirror"
password = "..."
queries = "all"             # or "misses"
percent = 100
transactions = true         # also BEGIN and COMMIT
```

Several addresses get equal parts of the load: each query or transaction goes to the node with the least to do. If a node does not answer, the others take over its part, until it is back.

`queries = "all"` sends everything that clients ask, so the other server gets the load the database would have without a cache. `"misses"` sends only what runs on the
database, so it gets the load that the database really has. Refreshes ahead of expiry are not sent.

Start small and look at the result:

```sh
funcache mirror on --percent 10
funcache mirror                      # how is it doing?
funcache mirror on --percent 100
funcache mirror --percent 300        # each query three times: more load than you have
funcache mirror --transactions false # each query by itself, to compare
funcache mirror off
```

These commands work at once, for this proxy, until it is started again. With `percent = 0` in the configuration, nothing is sent until you switch it on.

## What it tells you

```
On: 100% of all SELECTs, on up to 64 connections

  server         connections  finished  errors  average  version  state
  test-db1:3306            6    24,110      19  0.44 ms  9.7.0    ok
  test-db2:3306            6    24,101      18  0.43 ms  9.7.0    ok

48,211 queries finished, 37 of them with an error. 3 running, 0 waiting.
2 transactions open, 5,120 finished, 0 of them failed. On average they lasted 14 ms, the longest 2.1 s.
Not mirrored on purpose: 12 that lock rows.

Patterns, with their average time there and, over the same period, on the database:
  id                finished  errors  average  longest  database  query
  9b1f0c77a3e2d410        37      37  0.31 ms  1.02 ms   0.52 ms  SELECT ... 
  63066f99da9e708c    48,174       0  0.44 ms    12 ms   0.40 ms  SELECT ...

Last error of each pattern that had one:
  9b1f0c77a3e2d410  error 1305: FUNCTION shop.f does not exist
      USE shop; SELECT f(id) FROM ...
```

The examples of queries have their values, so only those who may change the proxy see them, not those with `admin.read_token`. `--json` has everything, and so has `GET /v1/mirror`.
[Prometheus](monitoring.md#prometheus-and-grafana) gets `funcache_mirror_*`, and the dashboard has a section for it. Assistants have the [tools](mcp.md) `mirroring` and `set_mirroring`.

If the other server stalls for a moment, queries wait: at most `max_wait` (1 second by default), and as many as fit into `max_memory`. Then they are dropped:

| Reason | Meaning |
|---|---|
| `late` | No connection was free within `max_wait`: the server is too slow for this load, or more transactions are open than there are `connections` |
| `full` | The queries that waited or ran needed more than `max_memory`, or arrived faster than FunCache could send them |
| `transaction` | The transaction that the query belongs to was dropped for one of these reasons, or lost its connection |
| `unreachable` | No server accepted a connection. It is tried again after 1 second, then after 2, 4, ... up to 30 |

## How queries run there

- The connection has the same current database, character set and session settings (such as `sql_mode` and `time_zone`) as that of the client. Settings the server does not know are listed by `funcache mirror`, and the
  queries run anyway. Prepared statements are sent as prepared statements.
- Sessions are read-only (`SET SESSION TRANSACTION READ ONLY`), so a stored function in a SELECT cannot change anything. Queries longer than `timeout` are ended.
- All run as one account. `CURRENT_USER()`, views and privileges that depend on the user may behave differently.
- A query can arrive before the replicated change that the client has just made.
- Not sent are locking reads (`FOR UPDATE`, `LOCK IN SHARE MODE`), `SELECT ... INTO`, queries with variables, of temporary tables, or with functions about the session such as `GET_LOCK()`, `SLEEP()`,
  `LAST_INSERT_ID()` and `USER()`, and queries of sessions in a state that FunCache cannot repeat. `funcache mirror` counts them. Statements with cursors, several statements in one packet, and SELECTs in stored
  procedures are not sent either, and not counted.
- Tested from MySQL to MySQL, from MariaDB to MariaDB, from MySQL to two FunDB nodes, and from FunDB to MySQL: accounts, session settings and transactions work the same way in all of them. Other pairs, such as MySQL to MariaDB, are not tested yet.
- FunCache refuses to mirror to the address of the database itself, and on MySQL with [monitoring](server-groups.md) also to other addresses of the primary.

## Transactions

When a client sends `BEGIN` or `START TRANSACTION`, also `WITH CONSISTENT SNAPSHOT`, a transaction starts on the other server. It has a connection for itself, gets the SELECTs of the client in the same order and at the
same time, and ends when that of the client ends: with `COMMIT` or `ROLLBACK`, with a statement that commits, or with the connection. So the other server has to keep its snapshots as long as your database has to.

- With `autocommit = 0`, a transaction starts with the first SELECT.
- The isolation level is the one that the client has set, with `SET TRANSACTION` or for its session. If it has set none, the default of the other server counts.
- Writes in the transaction are not sent, so the client may see its own changes, but the mirrored SELECT does not.
- A client that thinks for a while in a transaction occupies a connection there. Set `connections` higher than the number of transactions that are open at the same time. Without a free connection, the whole
  transaction is dropped, and `percent` also chooses whole transactions. If one falls behind its client by more than `max_wait`, the queries that are late are left out.
- `funcache mirror` shows `START TRANSACTION` and `COMMIT` as patterns with their times and errors, and how long transactions were open. To see what the snapshots cost, compare with `funcache mirror --transactions false`:
  then the same queries run each by itself.

## PostgreSQL

It works the same way, with these differences:

- PostgreSQL connections belong to one database, so there are separate ones for each database that clients use. They share the limit `connections`.
- Settings of the session go along: those of the connection (`options`), `SET`, and `search_path`, also when it is a default of the client's role.
- Sessions are read-only there (`default_transaction_read_only`). A function in a SELECT that writes fails with error 25006, which `funcache mirror` shows.
- `BEGIN` with its isolation level, `SET TRANSACTION ISOLATION LEVEL`, `COMMIT AND CHAIN` and `SET LOCAL` have the same effect there. So do drivers that send `BEGIN` together with the first query, such as that of Java. Savepoints are not sent.
- An error ends a transaction in PostgreSQL. If a query fails only there, a new transaction starts there, so that the other queries still run, with a new snapshot.
- If the other server is a hot standby, it refuses `SERIALIZABLE`. Such a transaction fails there at its first query, which `funcache mirror` shows.
- Results that a client reads in parts (fetch size) are read at once. Cursors made with `DECLARE` are not sent.
- While FunCache is short of [memory](running.md#memory-in-a-container), nothing is mirrored.
- Several statements in one message are not sent, and neither are queries sent in pipelines with `Flush`; `funcache mirror` counts the latter.
- A query that fails for the client is sent all the same, but not those that follow in its failed transaction.
- With a [monitoring account](postgresql.md), FunCache refuses to mirror to the database itself also by another address.
- Tested from PostgreSQL to PostgreSQL, 14 and 18, with the same version on both sides, and to a hot standby.

## MongoDB

`find`, `aggregate`, `count` and `distinct` are sent, with all parts of their results: FunCache reads them one after the other, whatever the client does. The commands, limits and reports are the same, with these differences:

- **Transactions are not repeated there.** A query in a transaction is sent by itself. `transactions` has no effect, and cannot be switched on.
- The mirrored query has the read preference of the client, or else `primaryPreferred`, so that the other server may be a secondary or a `mongos`.
- Not sent: writes, also `$out`, `$merge` and `findAndModify`; change streams and tailable cursors; and queries that FunCache does not understand.
- FunCache refuses to mirror to the database itself, also by another address. It does not recognize other members of the same replica set or cluster: queries there are load for your real database.
- Tested from a single server, a replica set and a sharded cluster to a single server, all of version 8.3.

## What it costs

Measured with MySQL and answers from local memory, where every microsecond shows, on one machine with 3 CPUs for the proxy and 8 clients:

| | average at 10,000 queries/s | most queries/s |
|---|---|---|
| not configured | 0.10 ms | 77,000 |
| configured, but off | 0.10 to 0.12 ms | the same |
| on, but the other server is away | 0.10 to 0.11 ms | 68,000 |
| on, every query also runs there | 0.13 to 0.17 ms | 57,000 |

The last line is the CPU time for running the queries there, which takes more than an answer from memory. It is spent in threads with the scheduling class `SCHED_IDLE`, which yield as soon as a client needs the CPU. If the CPUs of the proxy are busy,
fewer queries are mirrored, and more are dropped. The queue takes at most `max_memory`; a connection takes some memory in addition. A query waits up to 1 millisecond before it is sent.

With PostgreSQL 18, 8 clients of `pgbench -S -M prepared` and nothing answered from the cache (8 CPUs for the load, the proxy and both servers together; means of two runs of 4 seconds):

| | average at 5,000 queries/s | most queries/s |
|---|---|---|
| not configured | 0.29 ms | 27,100 |
| configured, but off | 0.28 ms | 27,500 |
| on, but the other server is away | 0.29 ms | 26,100 |
| on, every query also runs there | 0.32 ms | 19,500 |

In the last line, the second server takes its CPU time from the same 8 CPUs. On a machine of its own, it does not.
