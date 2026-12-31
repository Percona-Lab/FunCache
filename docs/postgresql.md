# PostgreSQL

> **Experimental.** Caching works: comments, rules, both protocols, refreshes, the shared tier, users, groups and limits, and [following changes](#following-changes).
> A group has one server: no replicas or failover yet. Written with an AI assistant; tested with versions 14 and 18.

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

Without this, a result lives until its TTL ends. With it, a result ends when its tables change, and the TTL can be long. Off by default.
[The page for MySQL](invalidation.md) explains minimum TTLs, what to check first and how to look at it (`funcache changes`); this is what differs.

**1. The server** needs `wal_level = logical` (a restart; on managed servers a parameter such as `rds.logical_replication`). Each database that is followed takes one replication slot, one WAL sender and one more connection.

**2. An account.** It can read all data, so give it a password of its own:

```sql
CREATE ROLE funcache_log LOGIN REPLICATION PASSWORD '...';
```

**3. The configuration:**

```toml
[invalidation]
enabled = true
user = "funcache_log"
password = "..."
# databases = ["shop"]       # default: all that the account may connect to
```

By default the busiest databases come first, and two slots and WAL senders stay free for others. `funcache changes` names databases that are not followed, and why. Their results are used for at most `fallback_ttl` (10 s).

**How it works.** One proxy reads the changes with a *temporary* slot and `test_decoding`, which is part of PostgreSQL, and tells the others.

- It creates nothing in your databases. There is no publication: one for all tables would make `UPDATE` and `DELETE` *fail* on tables without a primary key.
- The slot ends with its connection, so a proxy that is gone does not make the server keep WAL until its disk is full. After a lost connection all results count as changed.
- A change is announced when other sessions can see it, not when it is in the WAL.
- Views, partitions, inheritance and tables read by row-level security policies are resolved from the catalog. Cascades and what triggers write are in the stream anyway.
- `ALTER`, `DROP`, `CREATE OR REPLACE`, `GRANT`, policies, `REFRESH MATERIALIZED VIEW` and the like are not in the stream. FunCache then compares the catalog. This takes a moment, at most about 1 s in a small database.

**What can still be out of date**

| | |
|---|---|
| Every change, for a moment | about 10 ms in our tests; with `synchronous_commit = off` up to a second, since the WAL is written later |
| Unlogged and foreign tables, and views on them | their changes are not in the WAL: results end after `fallback_ttl` at the latest |
| Materialized views | change when they are refreshed, not when their tables do. This is what PostgreSQL does |
| Sequences read as a table, system catalogs | not followed: they have their TTL only |
| Views or policies with functions of yours that are not `IMMUTABLE` | the function may read any table, so every change ends these results |

**What it does to the server**

- **CPU**: each followed database makes the server decode *all* WAL once more. With small transactions (`pgbench -N`, 4,000 per second) this was 0.14 ms of CPU per transaction for one database and 0.25 ms for three, where the
  transaction itself took 0.56 ms. If only some databases matter, list them.
- **Network**: the stream has the content of all changed rows. FunCache reads the name of the table and drops the rest.
- **Large transactions** are decoded after their commit. Two million rows, inserted in 4 s, took about 15 s more. Meanwhile the results of this database are used for `fallback_ttl` only.
- **`DROP DATABASE`** and `CREATE DATABASE ... TEMPLATE` fail while someone is connected to the database, and FunCache is. Stop it or leave that database out.
- **At the start**, PostgreSQL waits for all transactions that have written something. One that is open for hours delays this, and `funcache changes` says so.
- **Synchronous replication** with `synchronous_standby_names = '*'` would count FunCache as a replica that has confirmed a commit. So it refuses to follow then. Name the replicas instead.

## Also needed

Built: cancelling a query (it arrives on a new connection and must reach the right server; not if a load balancer sends it to another proxy), TLS negotiation including the direct one of version 17, notices and notifications at any time,
`COPY`, pipelines, replication connections (not tested).

Not built: replicas and failover, the PROXY protocol, compression towards the server.

## How it is tested

- All 235 regression tests and 130 isolation tests of PostgreSQL 18 pass through FunCache as they do directly ([how](../tests/suites/README.md#postgresql)). With every possible query cached for an hour, all pass but one: it counts what
  a *login* has written, which is a change by another session.
- `tests/integration/pgcache.py` compares every byte of answers from the cache with those of the server, for some 30 sequences of messages, and tests what is described above, on versions 14 and 18, also with psycopg and asyncpg.
- `tests/integration/pgchanges.py` makes changes of every kind behind the back of FunCache, on versions 14 and 18: does each result end, and do others stay? Also while six clients read and one writes all the time, after a lost connection, a restart
  of the server, and the loss of the proxy that reads.
