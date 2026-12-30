# PostgreSQL

> **Experimental.** Caching works: comments, rules, both protocols, refreshes, the shared tier, users, groups and limits. FunCache does not [follow changes](#following-changes) of PostgreSQL yet, so results live as long as their TTL,
> and a group has one server: no replicas or failover yet. Written with an AI assistant; tested with versions 14 and 18.

The aim is the same as for MySQL: a transparent proxy that does not change what an application sees, knows no passwords, and caches only what it has been told to.
A server group gets `protocol = "postgresql"`:

```toml
protocol = "postgresql"        # or in a [[group]], next to groups for MySQL
listen = "0.0.0.0:6432"
[backend]
address = "db1:5432"
```

Comments (`/* sqlcache: ttl=30s */ select ...`), rules, quotas, limits, reports, metrics and the MCP server are the same as for MySQL. Settings that would have no effect yet are refused at start.

**Names of tables** in rules have three parts, all in lower case: `database.schema.table`, `database.schema.*`, `database.*` or `*`.

```sh
curl -X PUT localhost:6033/v1/rules/tables/shop.public.products -d '{"ttl": "30s"}'
```

## What is cached

- **Both protocols.** A simple query with one statement; and Parse, Bind, Describe, Execute and Sync for one statement, with a named statement or without, as drivers send them. On a hit nothing goes to the server: a statement that it does not
  have yet is prepared later, when it is needed. The two protocols have separate results, and so have text and binary formats.
- **What passes through:** several statements in one request, `COPY`, cursors, portals that are read in parts, everything with `FOR UPDATE`, and requests of more than 1 MB.
- **Settings.** All that can change a result is part of the key: `search_path`, time zone, `SET ROLE`, `SET LOCAL`, `set_config()`, settings of your own like `app.tenant` for row-level security. A rollback undoes them as in the server.
  `DO`, `CALL` and volatile functions written in SQL, PL/pgSQL and the like may change anything unseen: after one, the session caches nothing until `DISCARD ALL`.
- **Functions.** FunCache asks the server once which ones are volatile, also for yours. A query with a volatile function is cached only if a comment or a rule for this query says so. A stable function in SQL or PL/pgSQL may read any table, so a rule for
  tables or users is not enough there either. This believes what the function is declared as.
- **Temporary tables** can hide others of the same name: a session that created one does not cache queries on that name.
- **Its own changes** a session sees at once, also those by triggers, cascades, rules, partitions and through views. If a statement may have changed more than it names, the session uses none of its older results.

Users who share results in a group should see the same data: with row-level security or views that depend on `current_user`, do not put them in one group.

**Refreshes** run on an idle connection of a client with the same user and settings, or on connections of an account (`prefetch.user`). That account logs in as itself, so do not set it if row-level security or `current_user` decide about rows.

**Time limits** for queries use `statement_timeout`. A shorter one of the client stays in force.

FunCache asks the server a few questions of its own in the sessions of clients, never in a failed transaction: about functions and tables that it does not know yet (then remembered for 5 minutes), and `search_path` before version 18.

## Logins

FunCache passes the login on, and the server checks it, as with MySQL. Tested with PostgreSQL 18:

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

Not built yet. The plan: a temporary replication slot with `test_decoding`, which needs `wal_level = logical` and an account with `REPLICATION`.

- Not `pgoutput`: it needs a publication, and one for all tables makes `UPDATE` and `DELETE` *fail* on tables without a primary key. A cache must not do that.
- The slot is temporary, so a proxy that is gone never makes the server keep WAL until its disk is full. After a lost connection all results count as changed.
- A commit is in the WAL a moment before others see it. As with MySQL, a change is announced only when it is visible.
- `ALTER`, `DROP` and the like are not in the stream; `TRUNCATE` is. FunCache compares the catalog.
- Foreign tables and unlogged tables do not appear at all. Results that read them follow a TTL only.
- Views, inheritance and partitions are resolved from the catalog.

## Also needed

Built: cancelling a query (it arrives on a new connection and must reach the right server; not if a load balancer sends it to another proxy), TLS negotiation including the direct one of version 17, notices and notifications at any time,
`COPY`, pipelines, replication connections (not tested).

Not built: replicas and failover, the PROXY protocol, compression towards the server.

## How it is tested

- All 235 regression tests and 130 isolation tests of PostgreSQL 18 pass through FunCache as they do directly ([how](../tests/suites/README.md#postgresql)). With every possible query cached for an hour, all pass but one: it counts what
  a *login* has written, which is a change by another session.
- `tests/integration/pgcache.py` compares every byte of answers from the cache with those of the server, for some 30 sequences of messages, and tests what is described above, on versions 14 and 18, also with psycopg and asyncpg.
