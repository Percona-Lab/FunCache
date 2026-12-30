# PostgreSQL: design

> **Experimental.** Steps 1 and 2 of the order below are done: applications can connect, and everything passes through. **Nothing is cached yet.** The rest is a plan. Written with an AI assistant. Points marked *to test* are what we expect and have not tried.

The aim is the same as for MySQL: a transparent proxy that does not change what an application sees, knows no passwords, and caches only what it has been told to.
A server group gets `protocol = "postgresql"`:

```toml
protocol = "postgresql"        # or in a [[group]], next to groups for MySQL
listen = "0.0.0.0:6432"
[backend]
address = "db1:5432"
```

So far this allows one server, TLS, Unix sockets and limits for connections; settings that would have no effect yet are refused at start. Later, everything else in the configuration, the rules, quotas, reports, metrics and the MCP server stays as it is.

## What stays and what is new

| Stays | New |
|---|---|
| Cache tiers, compression, coalescing, refreshes, rules, tenants, statistics | `src/pgsql/`: messages, login, connections, session |
| Limits of the database | through `statement_timeout` |
| Marks of changed tables, the reader's lease, `min_ttl` | reading changes by logical decoding |
| Server groups and following the primary | asking `pg_is_in_recovery()` and the replay position |

The life of a cached query is in `src/query.rs`, apart from the MySQL protocol; a new protocol implements its trait `Protocol`.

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

This is built. FunCache passes the login on, and the server checks it, as with MySQL. Tested with PostgreSQL 18:

| Method in `pg_hba.conf` | Through FunCache |
|---|---|
| `scram-sha-256` | works. With TLS on both sides, see below |
| `md5` | works |
| `password`, and what looks the same to a client (LDAP, PAM, RADIUS; not tested) | works. If only the client has TLS, the login is refused, since the password would go to the server in the open; `backend.cleartext_logins = true` allows it |
| `trust`, `peer` | work for clients on the same machine. If the server lets FunCache in without asking anything because both are on one machine, clients from elsewhere are refused |
| `cert` | cannot work: only the client has the key of its certificate |
| GSSAPI (Kerberos), OAuth | not tested |

**SCRAM with TLS on both sides.** Client and server can bind the login to the certificate of the server, to detect somebody in the middle, and a proxy is just that. libpq (psql, psycopg), JDBC, Npgsql and pgx do so
without being asked; asyncpg and node-postgres do not. What works, any one of:

- Give FunCache the certificate and key of the server (`tls.cert`, `tls.key`). The login is bound to the certificate, not to the connection, so it stays protected and works with all clients, also with `channel_binding=require`.
- Clients connect with `channel_binding=disable` (JDBC: `channelBinding=disable`, Npgsql: `Channel Binding=Disable`). This is the way for managed databases, whose key nobody gets.
- FunCache reaches the server without TLS, on a network that you trust. On the same machine it does so by default (`backend.tls = "preferred"`).

Otherwise the client gets an error that says this. An option to log in with stored SCRAM keys may come later, off by default.

## Following changes

A logical replication slot with the built-in `pgoutput`, which needs `wal_level = logical` and a publication for all tables.

- The slot is temporary, so a proxy that is gone never makes the server keep WAL until its disk is full. After a lost connection all results count as changed. A lasting slot can be an option later.
- A commit is in the WAL a moment before others see it. As with MySQL, a change is announced only when it is visible (`pg_visible_in_snapshot`).
- `ALTER`, `DROP` and the like are not in the stream; `TRUNCATE` is. An event trigger can send a message into the stream; without permission for that, the proxy looks at the catalog once per second.
- Materialized views, foreign tables and unlogged tables do not appear at all. Results that read them follow their TTL only.
- Views, inheritance, partitions and cascades are resolved from the catalog.

## Also needed

Notices, and notifications at any time. These are built: cancelling a query (it arrives on a new connection and must reach the right server; not if a load balancer sends it to another proxy), TLS negotiation including the
direct one of version 17, `COPY`, pipelines, replication connections (not tested).

## Order

1. Move the common part out of `session.rs`. Done.
2. Messages, login, and passing everything through. Done: all 235 regression tests and 130 isolation tests of PostgreSQL 18 pass through FunCache, as they do directly ([how](../tests/suites/README.md#postgresql)).
3. Caching with both protocols, comments, rules and refreshes.
4. Following changes.
5. Replicas, failover, limits.

Versions 14 to 18.
