---
name: funcache-troubleshooting
description: Diagnose problems with the FunCache proxy for MySQL and MariaDB. Queries that are not cached although they should be, results that are too old, slow answers, refused logins, lost connections, errors that come from FunCache. Use when an application behind FunCache shows wrong or old data, connection errors, or no benefit from caching.
license: Apache-2.0
compatibility: Works best with the FunCache MCP server or the funcache command with access to the admin interface.
metadata:
  source: https://github.com/Percona-Lab/FunCache
---

# Problems with FunCache

First find out whether FunCache is involved: run the same statement directly on the database and through the proxy, with the same user. Then
look at `overview` (MCP) or `funcache status` and `funcache servers`; lines with PROBLEM or errors there come first.

## A query is not cached

`explain_query` (MCP), or `funcache explain "SELECT ..." --user USER --database DB`. Give the statement as the application sends it, with comments.

| Reason | Meaning and remedy |
|---|---|
| `no_rule` | Neither a comment nor a rule allows it. The result may also depend on the user: give the right one |
| `nondeterministic` | `NOW()`, `RAND()` and similar are not cached by table or user rules. Use a comment or a rule for the pattern |
| `rule_off`, `comment_off`, `table_limit` | A rule or comment with TTL 0 forbids it |
| `blocked` | A rule for the pattern refuses it: clients get an error |
| `session_off` | The connection has set `@sqlcache` (PostgreSQL: `sqlcache.hint`) to `off`. Set it to `''`, or give the query a comment |
| `in_transaction` | In a transaction or with autocommit off. See the skill `funcache-in-code` for each framework |
| `session_state` | The connection has temporary tables, locks, or ran `CALL`. A new or reset connection helps |
| `session_variable`, `session_function` | Uses `@x`, `LAST_INSERT_ID()` or similar, so the result belongs to the connection |
| `locking_read`, `select_into`, `not_select`, `multi_statement` | Always goes to the database |
| `tables_unknown`, `unparsed` | FunCache could not analyse it, so table rules do not apply. Use a rule for the pattern |

`explain` looks at the statement, not at the connection: it cannot see `in_transaction` or `session_state`. For a session with a setting, give it too: `--session 'ttl=30s'`. If it says `cached: true` and there are still
no hits, look at `not_cached` in `list_queries` for that pattern, and check:

- Is the application really connected to the proxy? The pattern must appear in `list_queries` with growing `calls`.
- Did the driver or client remove the comment? `mysql --skip-comments` does. Use `/*+ sqlcache: ttl=30s */`.
- Do the values differ in every call, such as a time with milliseconds? Then every call is another result.
- Do connections differ? Results are separate for each user, default schema, character set, time zone, SQL mode and other session settings, and for text and
  prepared statements.
- Is the result larger than `cache.max_result`, or does the query give warnings that may be different next time, or more than the server lists (`max_error_count`)? Neither is stored. With `with_warnings = false` in `[cache]`, no result with warnings is.
- Is the setting of the session written in a way that FunCache can read? `SET @sqlcache = ?` or `CONCAT(...)` counts as none.
- Is the TTL shorter than the time between two calls?

## A result is too old

1. Up to the TTL is intended. `explain_query` shows the TTL and what set it. If changes are followed (`changes`, `funcache changes`), up to the minimum TTL is
   intended, or `fallback_ttl` while there is a `PROBLEM`.
2. A connection sees its own writes, other connections may not. With a connection pool, "I saved it and the old value is still there" is this case. Read with
   `/* sqlcache: off */` after the write, or shorten the TTL.
3. Writes by triggers, and through a view to its base tables, are not recognized as the connection's own.
   With changes followed, look whether the table is in the list of `changes`. Not there: written with `sql_log_bin = 0`, on another server, or read by a stored function.
   With `[invalidation] writes = true`, only writes through FunCache are seen, and in MySQL and MariaDB no triggers, cascades or views.
4. On the port for replicas, results also depend on the lag: `funcache servers`.
5. As a first aid, `flush` the table or query. If the result is still old, it does not come from FunCache: check caches in the application
   and the lag of the replica.

## Cached, but often asked again

If changes are followed, every write to a table ends all results of that table. `changes` shows which tables do this most. A `min_ttl` helps if results may be
that old: ask first. If nothing is cached longer than 10 s, look for a `PROBLEM` in `changes`.

## It uses too much memory

In a container that was killed for memory (exit code 137, `OOMKilled`): set `memory.limit = "auto"`, see "Memory in a container" in running. `MemoryShort` in `funcache state` means that it does less to stay within the limit: give it more memory, or less `cache.local_size`.
`status` shows `memory`: `process`, `in_use` and `overhead`. The process should stay near `cache.local_size` plus 15 MB and 14 KB per connection; overhead reduces the space for results. More for a
short time is normal while large results are on their way. Builds until December 2026 could use several times `local_size` when results of very different sizes passed through: update.

## It is slow

- Compare `Answers from` in `report`: median and 95% for local, shared and database. If the database itself is slow, caching other queries is the
  only thing FunCache can do.
- `usage` shows `waiting` queries: a limit of request units was reached. They wait instead of failing. The same for
  limits of the database, in `users` and `groups` under *Limits of the database*. Raise the limit if it is not intended.
- A result is not found in the shared cache although another proxy has it: probably not worth it, see `shared_cache` in `explain`. If that says there are no cache nodes, start one: `funcache node`.
- Slow answers from the shared cache: the cache node is far away or busy. `overview` names nodes that do not answer; others take their place, after at most `shared.timeout` (0.2 s) for queries that were
  asking just then. If only some proxies cannot reach a node, look at the network and the firewall.
- More queries on the database for a while: was a cache node lost, or were all restarted at once? Their results have to be made again.
- `FoundationDB does not answer`: queries and cache nodes go on, but rules cannot be changed, and new nodes are not found. If changes are followed, results are used for `fallback_ttl` only.
- Slow login: the proxy opens a connection to the server for each client. Use a connection pool in the application, or `[pool]` in FunCache.

## Connections

| What the client sees | Cause |
|---|---|
| 1045 with a mention of FunCache | The user belongs to no server group of this port |
| 1045 without | The server refused the login. It sees the address of the proxy, so `'app'@'10.0.0.5'` must allow that one |
| 1203 with "(FunCache)" | `max_connections` of a user or group, see `list_rules` and `usage` |
| 1226 with "no turn after" | The user or group has reached a limit of the database (`database_running`, `database_time`, `database_queries`), and waited for `database_wait`. See `users`, `groups` |
| 3024 or 1969 | The server ended a query that ran too long: `database_timeout`, or a limit of the client or server |
| 1040 | `max_connections` of the server or of the proxy |
| 1148 (PostgreSQL 42501) with "is blocked" | A rule for this query pattern has `blocked`, see `list_rules`. The error has the id |
| 1226 (PostgreSQL 53400) with "query '...': no turn after" | The rule for this pattern allows only `database_running` at the same time |
| 3118 with "suspended (FunCache)" | An administrator suspended the user or the group, see `list_rules` |
| Connection lost | Idle connections are closed when another server becomes the primary. Applications must connect again; pools should test connections |
| `CursorNotFound` (MongoDB) now and then | Several proxies behind one address: clients need `loadBalanced=true` in the connection string |
| Ctrl-C or a query timeout does not end the query | MySQL with several proxies behind one address needs `[fdb]`, so that a `KILL` finds the proxy with the query |
| "no local port is free" in the log | More than about 28,000 connections from one address: set `backend.source` |
| "Too many open files" in the log | The limit for the process is too low, two files are needed per client |

When reporting a problem at https://github.com/Percona-Lab/FunCache/issues, include `funcache status`, the version of the server and the statement. Remove
passwords, addresses and data from them first.
