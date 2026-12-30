# PostgreSQL: design

> A plan, nothing of it is built yet. Written with an AI assistant. Points marked *to test* are what we expect and have not tried.

The aim is the same as for MySQL: a transparent proxy that does not change what an application sees, knows no passwords, and caches only what it has been told to.
A server group gets `protocol = "postgresql"`; everything else in the configuration, the rules, quotas, reports, metrics and the MCP server stays as it is.

## What stays and what is new

| Stays | New |
|---|---|
| Cache tiers, compression, coalescing, refreshes, rules, tenants, statistics | `src/pgsql/`: messages, login, connections, session |
| Limits of the database | through `statement_timeout` |
| Marks of changed tables, the reader's lease, `min_ttl` | reading changes by logical decoding |
| Server groups and following the primary | asking `pg_is_in_recovery()` and the replay position |

`session.rs` mixes the MySQL protocol with the life of a cached query. The second part moves out first, with the MySQL tests as the safety net, so that both protocols share it.

## Queries

Most drivers use the extended protocol: Parse, Bind, Execute, Sync. So it comes first, together with simple queries.

- A result is cached if Bind, Execute without a row limit, and Sync belong together. Portals that are read in parts, pipelines with several statements, `COPY` and `LISTEN` pass through.
- The key has the text, types and values of the parameters, the formats of parameters and results, the user, the database, and the settings of the session.
- Parse always goes to the server, so that a named statement exists there when it is needed. That is one round trip per statement and connection, not per query.
- The stored response ends before ReadyForQuery, since that has the transaction state of the session.
- Settings: `SET`, `SET ROLE` and `search_path` are part of the key. `set_config()` in a query, or a call of a function that may contain it, makes the state unknown: no caching until `DISCARD ALL` or `RESET ALL`.
- Functions: PostgreSQL knows which are volatile (`pg_proc.provolatile`), also for functions of the user. That is better than the list that MySQL needs. Queries with volatile functions are not cached unless a comment or rule asks for it.
- Temporary tables can hide others of the same name: a session that created one stops caching queries on that name.
- Row-level security depends on the user and on settings, both in the key.

## Logins

SCRAM can be relayed like the logins of MySQL: the server checks the proof, and the proxy never has the password. There is one exception. With TLS on both sides, client and server can bind the login
to the TLS connection, which exists to detect somebody in the middle, and a proxy is just that. We would hide the offer, but the client then says that it could have done it, and the server refuses (*to test* with libpq, JDBC, Npgsql, pgx).
What works in that case:

1. the client connects with `channel_binding=disable`, or
2. the proxy reaches the server without TLS, by a Unix socket or a private network, or
3. the proxy has the SCRAM keys of the user (not the password) from a file and logs in itself.

The first version has 1 and 2, with a clear error message. 3 would be an option, off by default. It matters for managed databases that insist on TLS.

## Following changes

A logical replication slot with the built-in `pgoutput`, which needs `wal_level = logical` and a publication for all tables.

- The slot is temporary, so a proxy that is gone never makes the server keep WAL until its disk is full. After a lost connection all results count as changed. A lasting slot can be an option later.
- A commit is in the WAL a moment before others see it. As with MySQL, a change is announced only when it is visible (`pg_visible_in_snapshot`).
- `ALTER`, `DROP` and the like are not in the stream; `TRUNCATE` is. An event trigger can send a message into the stream; without permission for that, the proxy looks at the catalog once per second.
- Materialized views, foreign tables and unlogged tables do not appear at all. Results that read them follow their TTL only.
- Views, inheritance, partitions and cascades are resolved from the catalog.

## Also needed

Cancelling a query (it arrives on a new connection and must reach the right server), TLS negotiation including the direct one of version 17, notices, and notifications at any time.

## Order

1. Move the common part out of `session.rs`.
2. Messages, login, and passing everything through. Checked by running PostgreSQL's own regression tests side by side, as for [MySQL and MariaDB](../tests/suites/README.md).
3. Caching with both protocols, comments, rules and refreshes.
4. Following changes.
5. Replicas, failover, limits.

Versions 14 to 18.
