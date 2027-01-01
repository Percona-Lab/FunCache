---
name: funcache-in-code
description: Use the FunCache database cache from application code. Add cache hints (/* sqlcache: ttl=30s */) to MySQL or MariaDB queries in plain SQL or through an ORM (SQLAlchemy, Django, ActiveRecord, Laravel, Doctrine, Knex, TypeORM, Sequelize, Drizzle, GORM, Hibernate, Entity Framework), choose how old results may be, and write queries so that they can be cached. Use when an application connects through FunCache, when code contains sqlcache comments, or when asked to cache the results of MySQL queries without a separate cache in the application.
license: Apache-2.0
metadata:
  source: https://github.com/Percona-Lab/FunCache
---

# Caching queries from application code

FunCache is a proxy between the application and MySQL or MariaDB. The application connects to it as if it were the server, with the
same user and password. A query is cached when a comment in it says so, or a rule in the proxy does. No cache client, cache keys or
invalidation code are needed.

```sql
SELECT /* sqlcache: ttl=30s */ id, name, price FROM products WHERE category_id = 5
```

| Comment | Meaning |
|---|---|
| `sqlcache: ttl=30s` | The result may be up to 30 s old. Units: `ms`, `s`, `m`, `h`, `d` |
| `sqlcache: ttl=10m, min_ttl=5s` | If FunCache follows changes in the database: use the result for 5 s in any case, then until its data changes, at most 10 min |
| `sqlcache: off` | Never answer this query from the cache |
| `sqlcache: ttl=30s, refresh` | Ask the database now, and store the new result for others |
| `sqlcache: ttl=30s, prefetch=off` | Do not refresh the result before it expires |

`/* */`, `/*+ */` and `-- ` comments work, anywhere in the statement. Without FunCache the comment does nothing, so the code also runs with a
direct connection. (Use `/* */` then: MySQL warns about unknown hints in `/*+ */`.)

**For all queries of a connection**, such as a report whose SQL cannot be changed: `SET @sqlcache = 'ttl=30s'` (PostgreSQL: `SET sqlcache.hint = 'ttl=30s'`, or `SET LOCAL` in a
transaction), with the same words except `refresh`. `'off'` keeps the session away from the cache, `''` ends the setting. Comments and query rules count more. Write the value into the statement, not as a parameter.
**In a connection pool** set it back afterwards, unless the pool resets connections: the next user of the connection would get cached results without knowing it.

## Steps

1. **Check that the connection goes through FunCache**, usually another host or port than the database. If there is none, the comments have
   no effect; say so.
2. **Find the queries that are worth it**: run often with the same values, or slow, and read by many users. With access to the FunCache
   MCP server, call `list_queries` or `report`; otherwise look at the code. A query that runs once per user and
   page is not worth it, whatever it costs.
3. **Find out how old the data may be.** This is a decision about the product, not a technical one. If the code or its documentation
   does not answer it, ask, and offer a proposal from the table below.
4. **Add the comment** in the way of the framework: see [references/frameworks.md](references/frameworks.md). Prefer one helper or a named
   constant over the same literal in many places.
5. **Look for transactions.** By default, queries in a transaction always go to the database. Some frameworks open one around
   everything: see below.
6. **Check it.** `funcache explain "SELECT ..." --user app --database shop`, or the MCP tool `explain_query`, says whether it
   would be cached and why not. Then compare the counters in `funcache queries --since 10m` after running the code.

## How old may it be?

| Data | Start with |
|---|---|
| Countries, categories, feature flags, configuration | `5m` to `1h` |
| Product lists, articles, search results, rankings | `10s` to `1m` |
| Counters and dashboards | `1s` to `10s` |
| The same query from many clients at the same moment | `1s`: already removes most of the load |
| Balance, stock during checkout, permissions, sessions, anything that decides about money or access | do not cache |

A longer time than needed gains little: a query that runs 10 times per second is answered from the cache in 90% of the cases with 1 s, in 99% with
10 s and in 99.8% with 1 min.

## What to rely on

- A result is never older than its TTL, counted from the start of the query that produced it.
- A connection sees its own writes: after it changes a table, it gets no result from before that. **Other connections may, within the TTL.**
  With a connection pool, the next request of the same person can use another connection. Where they must see their
  change at once, read with `sqlcache: off` (or `refresh`) after the write.
- Writes made by triggers, or to the base tables of a view, are not recognized as the connection's own.
- **An administrator can let FunCache follow the changes in the database** (`[invalidation]`; `overview` or `funcache changes` says if it does).
  Results then also end when one of their tables changes, usually some tens of milliseconds later, so TTLs can be longer. `min_ttl` is for tables that change
  all the time; it means that results may be that old although the data has changed, so ask as you would for a TTL. Without this
  setting `min_ttl` does nothing: do not choose a long TTL that relies on it unless you know that it is on. With `writes = true` instead, only writes that pass through FunCache
  are seen, so a result may be as old as its TTL after any other write.
- Each database user has results of their own, unless an administrator lets several users share them.
- Popular results are refreshed before they expire, so usually nobody waits when they do.
- If many clients ask for the same missing result, the query runs once.

## Write queries that can be cached

- **Values that differ in every call make every call a new result.** The usual one is a time: `WHERE created > '2026-12-30 10:15:42.123'`. Round it
  in the application to the minute or hour, as far as the meaning allows.
- `NOW()`, `CURDATE()`, `RAND()`, `UUID()`: with a comment they are cached, with the value from when the result was stored. That is right for
  "the last 24 hours" with a short TTL, and wrong for picking at random.
- Do not put request ids, trace ids or user names into the SQL text outside of comments. Comments don't matter.
- Text and prepared statements are both cached, but they do not share results. Use one kind for a query.
- Ask only for the data you need. Results above 4 MB (`cache.max_result`) are not cached.
- Do not select per-user data together with common data. Two queries, of which one can be cached, are better.

Never cached, whatever the comment says: anything but a single `SELECT`; `FOR UPDATE` and `LOCK IN SHARE MODE`; `SELECT ... INTO`; `SQL_CALC_FOUND_ROWS`; queries
with user or session variables, `LAST_INSERT_ID()`, `SLEEP()`, `GET_LOCK()`; results with warnings that say more than that a value did not fit or syntax is deprecated; connections with temporary tables of
the same name, locked tables, or after `CALL`.

A stored function in a query is assumed to only read. Do not cache queries whose functions write.

## Transactions

Reads inside a transaction, or with `autocommit=0`, always ask the database. If nothing is cached although the comments are there, this is the first
thing to check:

- **SQLAlchemy** starts a transaction by default. Use an engine with `isolation_level="AUTOCOMMIT"` for reads that may be cached.
- **Django** with `ATOMIC_REQUESTS`, **Spring** `@Transactional`, Rails `transaction do`: do the cached read before or outside of them.
- **PyMySQL, mysqlclient, Connector/Python** have autocommit off by default. Turn it on.

An administrator can allow the cache until the first write of a transaction (`in_transaction = "until_write"`). Then such a read does not belong to
the snapshot of the transaction. Do not suggest it to applications that rely on repeatable reads.
